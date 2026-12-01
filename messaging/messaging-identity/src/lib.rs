//! Node identity: Ed25519 keys, the member records an issuer signs, LSA, announcement
//! and Publish signing, and verification against the members of one mesh
//! (docs/adr/0044).
//!
//! Pure: key material arrives as bytes chosen by the caller, so randomness stays injectable.
//! An LSA becomes a [`VerifiedLsa`] only by being signed here or verified by
//! [`Membership::verify`], so code holding a `VerifiedLsa` never needs to re-check it.
//!
//! ```
//! use messaging_identity::{Issuer, Membership, NodeKey, public_key};
//! use messaging_wire::{MeshId, NeighborList, NodeId, Subscriptions};
//!
//! let issuer = Issuer::from_seed([9; 32]);
//! let mesh = MeshId::from_bytes([1; 16]);
//! let record = issuer.issue(mesh, NodeId::from_raw(1), public_key([1; 32]), 1)?;
//! let members = Membership::new(issuer.public_key(), mesh, [record])?;
//! let alice = NodeKey::new([1; 32], &members)?;
//!
//! let lsa = alice
//!     .sign_lsa(1, 0, NeighborList::default(), Subscriptions::default(), 60_000)
//!     .into_lsa();
//! let verified = members.verify(lsa)?;
//! assert_eq!(verified.body().origin, NodeId::from_raw(1));
//! # Ok::<(), Box<dyn std::error::Error>>(())
//! ```

mod error;
mod key;
mod membership;

pub use error::{InvalidKeyError, MembershipError, NotAMemberError, VerifyError, VerifyErrorKind};
pub use key::{Issuer, NodeKey, public_key};
pub use membership::{Membership, VerifiedAnnounce, VerifiedLsa, VerifiedPublish};

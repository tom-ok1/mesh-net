//! Node identity: Ed25519 keys, LSA, announcement and Publish signing, and verification against
//! a static trust list.
//!
//! Pure: key material arrives as bytes chosen by the caller, so randomness stays injectable.
//! An LSA becomes a [`VerifiedLsa`] only by being signed here or verified by
//! [`TrustedKeys::verify`], so code holding a `VerifiedLsa` never needs to re-check it.
//!
//! ```
//! use messaging_identity::{NodeKey, TrustedKeys};
//! use messaging_wire::{NeighborList, Subscriptions};
//!
//! let alice = NodeKey::from_seed([1; 32]);
//! let trusted = TrustedKeys::new([alice.node_id()])?;
//!
//! let lsa = alice
//!     .sign_lsa(1, 0, NeighborList::default(), Subscriptions::default(), 60_000)
//!     .into_lsa();
//! let verified = trusted.verify(lsa)?;
//! assert_eq!(verified.body().origin, alice.node_id());
//! # Ok::<(), Box<dyn std::error::Error>>(())
//! ```

mod error;
mod key;
mod trust;

pub use error::{InvalidKeyError, VerifyError, VerifyErrorKind};
pub use key::NodeKey;
pub use trust::{TrustedKeys, VerifiedAnnounce, VerifiedLsa, VerifiedPublish};

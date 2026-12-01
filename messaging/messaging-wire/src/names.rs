use std::collections::BTreeMap;
use std::fmt;

use crate::types::{NodeId, NodeName};

/// The short names of nodes: which [`NodeName`] stands for which [`NodeId`] in a
/// frame (docs/adr/0043). One name names one node and one node has one name.
///
/// Two nodes use names on a link only while both hold the same names, which each
/// tells the other by [`Names::digest`] in its Hello.
///
/// ```
/// use messaging_wire::{Names, NodeId, NodeName};
///
/// let a = NodeId::from_bytes([1; 32]);
/// let names = Names::new([(NodeName::from_raw(7), a)])?;
/// assert_eq!(names.name_of(&a), Some(NodeName::from_raw(7)));
/// assert_eq!(names.node_named(NodeName::from_raw(7)), Some(a));
/// assert!(names.digest().is_some());
/// assert_eq!(Names::default().digest(), None);
/// # Ok::<(), messaging_wire::NamesError>(())
/// ```
#[derive(Debug, Clone, Default, PartialEq, Eq)]
pub struct Names {
    by_name: BTreeMap<NodeName, NodeId>,
    by_id: BTreeMap<NodeId, NodeName>,
    digest: Option<u32>,
}

impl Names {
    /// Builds the names from pairs in any order.
    ///
    /// # Errors
    ///
    /// Returns [`NamesError`] if a name is given to two nodes or a node has two
    /// names. A pair given twice is one pair.
    pub fn new(pairs: impl IntoIterator<Item = (NodeName, NodeId)>) -> Result<Self, NamesError> {
        let mut names = Self::default();
        for (name, id) in pairs {
            if names.by_name.get(&name).is_some_and(|held| *held != id) {
                return Err(NamesError::NameOfTwoNodes(name));
            }
            if names.by_id.get(&id).is_some_and(|held| *held != name) {
                return Err(NamesError::NodeWithTwoNames(id));
            }
            names.by_name.insert(name, id);
            names.by_id.insert(id, name);
        }
        names.digest = names.digested();
        Ok(names)
    }

    /// The name of `id`, if it has one.
    #[must_use]
    pub fn name_of(&self, id: &NodeId) -> Option<NodeName> {
        self.by_id.get(id).copied()
    }

    /// The node `name` stands for, if any.
    #[must_use]
    pub fn node_named(&self, name: NodeName) -> Option<NodeId> {
        self.by_name.get(&name).copied()
    }

    /// Whether no node has a name.
    #[must_use]
    pub fn is_empty(&self) -> bool {
        self.by_name.is_empty()
    }

    /// The pairs in ascending order of name.
    pub fn iter(&self) -> impl Iterator<Item = (NodeName, NodeId)> + '_ {
        self.by_name.iter().map(|(name, id)| (*name, *id))
    }

    /// A number that two sets of names share when they are the same set, and `None`
    /// when no node has a name. It catches lists that differ by mistake; it is not a
    /// proof against a peer that lies, and a link's peer is trusted.
    #[must_use]
    pub fn digest(&self) -> Option<u32> {
        self.digest
    }

    fn digested(&self) -> Option<u32> {
        if self.is_empty() {
            return None;
        }
        let mut hash: u64 = 0xcbf2_9ce4_8422_2325;
        let mut mix = |byte: u8| {
            hash ^= u64::from(byte);
            hash = hash.wrapping_mul(0x0000_0100_0000_01b3);
        };
        for (name, id) in &self.by_name {
            name.as_raw().to_be_bytes().into_iter().for_each(&mut mix);
            id.as_bytes().iter().copied().for_each(&mut mix);
        }
        u32::try_from((hash >> 32) ^ (hash & u64::from(u32::MAX))).ok()
    }
}

/// Why a list of names was refused.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
#[non_exhaustive]
pub enum NamesError {
    /// The name is given to two different nodes.
    NameOfTwoNodes(NodeName),
    /// The node is given two different names.
    NodeWithTwoNames(NodeId),
}

impl fmt::Display for NamesError {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        match self {
            NamesError::NameOfTwoNodes(name) => write!(f, "the name {name} is given to two nodes"),
            NamesError::NodeWithTwoNames(id) => write!(f, "the node {id} is given two names"),
        }
    }
}

impl std::error::Error for NamesError {}

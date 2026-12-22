use std::collections::{BTreeMap, BTreeSet};

use crate::announce::AddrList;
use crate::error::{CapacityError, DecodeError, DecodeErrorKind};
use crate::reader::Reader;
use crate::types::{Cost, NeighborList, NetworkName, NodeId};

pub const MAX_NETWORKS: usize = 16;

#[derive(Debug, Clone, Default, PartialEq, Eq, Hash)]
pub struct NetworkStatement {
    pub cost: Cost,
    pub addrs: AddrList,
    pub neighbors: NeighborList,
}

#[derive(Debug, Clone, Default, PartialEq, Eq, Hash)]
pub struct NetworkTable {
    networks: BTreeMap<NetworkName, NetworkStatement>,
}

impl NetworkTable {
    pub fn new(
        mut networks: BTreeMap<NetworkName, NetworkStatement>,
    ) -> Result<Self, CapacityError> {
        if networks.len() > MAX_NETWORKS {
            return Err(CapacityError::new(
                "network table",
                networks.len(),
                MAX_NETWORKS,
            ));
        }
        for network in networks.values_mut() {
            network.addrs.canonicalize();
        }
        Ok(Self { networks })
    }

    #[must_use]
    pub fn get(&self, name: NetworkName) -> Option<&NetworkStatement> {
        self.networks.get(&name)
    }

    pub fn iter(&self) -> impl Iterator<Item = (NetworkName, &NetworkStatement)> {
        self.networks.iter().map(|(name, network)| (*name, network))
    }

    #[must_use]
    pub fn neighbors(&self) -> BTreeSet<NodeId> {
        self.networks
            .values()
            .flat_map(|network| network.neighbors.as_slice())
            .copied()
            .collect()
    }

    pub(crate) fn encoded_len(&self) -> usize {
        let networks: usize = self
            .iter()
            .map(|(name, network)| {
                1 + name.as_str().len()
                    + 2
                    + network.addrs.encoded_len()
                    + network.neighbors.encoded_len()
            })
            .sum();
        1 + networks
    }

    pub(crate) fn encode_into(&self, out: &mut Vec<u8>) {
        out.push(u8::try_from(self.networks.len()).unwrap_or(u8::MAX));
        for (name, network) in self.iter() {
            let name = name.as_str().as_bytes();
            out.push(u8::try_from(name.len()).unwrap_or(u8::MAX));
            out.extend_from_slice(name);
            out.extend_from_slice(&network.cost.as_raw().to_be_bytes());
            network.addrs.encode_into(out);
            network.neighbors.encode_into(out);
        }
    }

    pub(crate) fn decode_from(r: &mut Reader<'_>) -> Result<Self, DecodeError> {
        let count = usize::from(r.u8()?);
        if count > MAX_NETWORKS {
            return Err(DecodeError::new(DecodeErrorKind::TooManyNetworks));
        }
        let mut networks: BTreeMap<NetworkName, NetworkStatement> = BTreeMap::new();
        for _ in 0..count {
            let len = usize::from(r.u8()?);
            let name = std::str::from_utf8(r.take(len)?)
                .ok()
                .and_then(|name| NetworkName::new(name).ok())
                .ok_or_else(|| DecodeError::new(DecodeErrorKind::InvalidNetworkName))?;
            if networks
                .last_key_value()
                .is_some_and(|(last, _)| *last >= name)
            {
                return Err(DecodeError::new(DecodeErrorKind::NetworksNotCanonical));
            }
            let raw = r.u16()?;
            let cost =
                Cost::new(raw).map_err(|_| DecodeError::new(DecodeErrorKind::InvalidCost(raw)))?;
            let addrs = AddrList::decode_from(r)?;
            if !addrs.is_canonical() {
                return Err(DecodeError::new(DecodeErrorKind::AddrsNotCanonical));
            }
            let neighbors = NeighborList::decode_from(r)?;
            networks.insert(
                name,
                NetworkStatement {
                    cost,
                    addrs,
                    neighbors,
                },
            );
        }
        Ok(Self { networks })
    }
}

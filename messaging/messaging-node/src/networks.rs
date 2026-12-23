use std::collections::BTreeMap;
use std::fmt;
use std::net::{IpAddr, SocketAddr};
use std::str::FromStr;

use messaging_link_quinn::{
    AddressRange, Coverage, InterfacePattern, Network, QuicAddr, validate_networks,
};
use model::{Cost, NetworkName};

#[derive(Debug, Clone, Default, PartialEq, Eq)]
pub enum Networks {
    #[default]
    Unlisted,
    Listed(Vec<ListedNetwork>),
}

#[derive(Debug, Clone, PartialEq, Eq)]
#[non_exhaustive]
pub struct ListedNetwork {
    pub name: NetworkName,
    pub interfaces: Vec<InterfacePattern>,
    pub addresses: Vec<AddressRange>,
    pub cost: Cost,
}

impl ListedNetwork {
    #[must_use]
    pub fn new(name: NetworkName) -> Self {
        Self {
            name,
            interfaces: Vec::new(),
            addresses: Vec::new(),
            cost: Cost::DEFAULT,
        }
    }

    fn on(self) -> Network {
        Network {
            name: self.name,
            interfaces: self.interfaces,
            addresses: self.addresses,
        }
    }
}

#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub struct Seed {
    pub network: NetworkName,
    pub addr: SocketAddr,
}

impl Seed {
    pub(crate) fn on_its_network(self) -> (NetworkName, QuicAddr) {
        (self.network, QuicAddr::on(self.network, self.addr))
    }
}

impl From<SocketAddr> for Seed {
    fn from(addr: SocketAddr) -> Self {
        Self {
            network: NetworkName::DEFAULT,
            addr,
        }
    }
}

impl FromStr for Seed {
    type Err = String;

    fn from_str(text: &str) -> Result<Self, Self::Err> {
        let (network, addr) = match text.split_once('=') {
            Some((name, addr)) => (
                NetworkName::new(name)
                    .map_err(|e| format!("{name:?} cannot name a network: {e}"))?,
                addr,
            ),
            None => (NetworkName::DEFAULT, text),
        };
        let addr = addr
            .parse()
            .map_err(|e| format!("{addr:?} is not a socket address: {e}"))?;
        Ok(Self { network, addr })
    }
}

impl Networks {
    pub(crate) fn validate(&self, listen: SocketAddr, dial: &[Seed]) -> Result<(), NetworksError> {
        if let Self::Listed(networks) = self {
            let on: Vec<Network> = networks.iter().cloned().map(ListedNetwork::on).collect();
            validate_networks(&on, listen).map_err(NetworksError::new)?;
        }
        for Seed { network, addr } in dial {
            let why = match self {
                Self::Unlisted if *network == NetworkName::DEFAULT => undialable(addr, listen),
                Self::Listed(on) if on.iter().any(|on| on.name == *network) => {
                    undialable(addr, listen).or_else(|| of_one_machine(addr))
                }
                Self::Unlisted | Self::Listed(_) => Some("is on none of the networks of the node"),
            };
            if let Some(why) = why {
                return Err(NetworksError::new(format_args!(
                    "the seed {addr} of the network {network} {why}"
                )));
            }
        }
        Ok(())
    }

    pub(crate) fn coverage(self) -> Coverage {
        match self {
            Self::Unlisted => Coverage::AnyInterface,
            Self::Listed(networks) => {
                Coverage::Networks(networks.into_iter().map(ListedNetwork::on).collect())
            }
        }
    }

    pub(crate) fn costs(&self) -> BTreeMap<NetworkName, Cost> {
        match self {
            Self::Unlisted => BTreeMap::new(),
            Self::Listed(networks) => networks.iter().map(|on| (on.name, on.cost)).collect(),
        }
    }
}

fn undialable(seed: &SocketAddr, listen: SocketAddr) -> Option<&'static str> {
    let ip = seed.ip();
    let many_or_none = match ip.to_canonical() {
        IpAddr::V4(ip) => ip.is_unspecified() || ip.is_multicast() || ip.is_broadcast(),
        IpAddr::V6(ip) => ip.is_unspecified() || ip.is_multicast(),
    };
    if seed.port() == 0 {
        Some("has no port")
    } else if many_or_none {
        Some("is no address of a node")
    } else if ip.is_ipv6() && listen.is_ipv4() {
        Some("is an IPv6 address, and the node listens on IPv4 alone")
    } else {
        None
    }
}

fn of_one_machine(seed: &SocketAddr) -> Option<&'static str> {
    matches!(seed, SocketAddr::V6(v6) if v6.scope_id() != 0)
        .then_some("names an interface by its number, which differs from machine to machine")
}

#[derive(Debug, Clone, PartialEq, Eq)]
pub struct NetworksError {
    reason: String,
}

impl NetworksError {
    fn new(reason: impl fmt::Display) -> Self {
        Self {
            reason: reason.to_string(),
        }
    }
}

impl fmt::Display for NetworksError {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        write!(f, "invalid networks: {}", self.reason)
    }
}

impl std::error::Error for NetworksError {}

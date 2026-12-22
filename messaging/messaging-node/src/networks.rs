use std::collections::BTreeMap;
use std::fmt;
use std::net::SocketAddr;

use messaging_link_quinn::{
    AddressRange, Coverage, Discovery, InterfacePattern, Network, QuicAddr, validate_networks,
};
use model::{Cost, NetworkName};

#[derive(Debug, Clone, PartialEq, Eq)]
pub enum Networks {
    Unlisted {
        discovery: Discovery,
        seeds: Vec<SocketAddr>,
    },
    Listed(Vec<ListedNetwork>),
}

#[derive(Debug, Clone, PartialEq, Eq)]
#[non_exhaustive]
pub struct ListedNetwork {
    pub name: NetworkName,
    pub interfaces: Vec<InterfacePattern>,
    pub addresses: Vec<AddressRange>,
    pub discovery: Discovery,
    pub seeds: Vec<SocketAddr>,
    pub cost: Cost,
}

impl ListedNetwork {
    #[must_use]
    pub fn new(name: NetworkName) -> Self {
        Self {
            name,
            interfaces: Vec::new(),
            addresses: Vec::new(),
            discovery: Discovery::LINK_LOCAL,
            seeds: Vec::new(),
            cost: Cost::DEFAULT,
        }
    }

    fn on(self) -> Network {
        Network {
            name: self.name,
            interfaces: self.interfaces,
            addresses: self.addresses,
            discovery: self.discovery,
        }
    }
}

type Seeds = Vec<(NetworkName, QuicAddr)>;

impl Networks {
    pub(crate) fn validate(&self, listen: SocketAddr) -> Result<(), NetworksError> {
        let Self::Listed(networks) = self else {
            return Ok(());
        };
        let on: Vec<Network> = networks.iter().cloned().map(ListedNetwork::on).collect();
        validate_networks(&on, listen).map_err(NetworksError::new)?;
        for network in networks {
            for seed in &network.seeds {
                if let Some(why) = undialable(seed, listen) {
                    return Err(NetworksError::new(format_args!(
                        "the seed {seed} of the network {} {why}",
                        network.name
                    )));
                }
            }
        }
        Ok(())
    }

    pub(crate) fn split(self) -> (Coverage, BTreeMap<NetworkName, Cost>, Seeds) {
        match self {
            Self::Unlisted { discovery, seeds } => (
                Coverage::AnyInterface(discovery),
                BTreeMap::new(),
                seeds
                    .into_iter()
                    .map(|addr| (NetworkName::DEFAULT, QuicAddr::from(addr)))
                    .collect(),
            ),
            Self::Listed(networks) => (
                Coverage::Networks(networks.iter().cloned().map(ListedNetwork::on).collect()),
                networks.iter().map(|on| (on.name, on.cost)).collect(),
                networks
                    .iter()
                    .flat_map(|on| on.seeds.iter().map(|addr| seed(on.name, *addr)))
                    .collect(),
            ),
        }
    }
}

fn seed(network: NetworkName, addr: SocketAddr) -> (NetworkName, QuicAddr) {
    (network, QuicAddr::on(network, addr))
}

fn undialable(seed: &SocketAddr, listen: SocketAddr) -> Option<&'static str> {
    let ip = seed.ip();
    if seed.port() == 0 {
        Some("has no port")
    } else if ip.is_unspecified() || ip.is_multicast() {
        Some("is no address of a node")
    } else if matches!(seed, SocketAddr::V6(v6) if v6.scope_id() != 0) {
        Some("names an interface by its number, which differs from machine to machine")
    } else if ip.is_ipv6() && listen.is_ipv4() {
        Some("is an IPv6 address, and the node listens on IPv4 alone")
    } else {
        None
    }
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

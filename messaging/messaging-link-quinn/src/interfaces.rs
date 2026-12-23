use std::collections::BTreeMap;
use std::collections::btree_map::Entry;
use std::fmt;
use std::net::{IpAddr, Ipv4Addr, Ipv6Addr};
use std::str::FromStr;

use messaging_link::{AttachmentId, NetworkName};
use nix::ifaddrs::getifaddrs;
use nix::net::if_::{InterfaceFlags, if_indextoname, if_nametoindex};
use nix::sys::socket::SockaddrStorage;

use crate::networks::Network;

const LONGEST_INTERFACE_NAME: usize = 15;
const MOST_ROUTABLE: usize = 7;

#[derive(Debug, Clone, PartialEq, Eq)]
pub struct Interface {
    pub index: u32,
    pub name: String,
    pub loopback: bool,
    pub multicast: bool,
    pub addresses: Vec<InterfaceAddress>,
}

#[derive(Debug, Clone, Copy, PartialEq, Eq, PartialOrd, Ord)]
pub struct InterfaceAddress {
    pub ip: IpAddr,
    pub prefix: u8,
}

impl InterfaceAddress {
    pub(crate) fn on_link(self) -> AddressRange {
        AddressRange::around(self.ip, self.prefix)
    }
}

#[derive(Debug, Clone, Copy, PartialEq, Eq, PartialOrd, Ord)]
pub struct AddressRange {
    first: IpAddr,
    prefix: u8,
}

impl AddressRange {
    fn around(ip: IpAddr, prefix: u8) -> Self {
        let first = match ip {
            IpAddr::V4(ip) => {
                let host = u32::MAX.checked_shr(prefix.into()).unwrap_or(0);
                IpAddr::V4(Ipv4Addr::from_bits(ip.to_bits() & !host))
            }
            IpAddr::V6(ip) => {
                let host = u128::MAX.checked_shr(prefix.into()).unwrap_or(0);
                IpAddr::V6(Ipv6Addr::from_bits(ip.to_bits() & !host))
            }
        };
        Self { first, prefix }
    }

    #[must_use]
    pub fn contains(&self, ip: IpAddr) -> bool {
        self.first.is_ipv4() == ip.is_ipv4() && Self::around(ip, self.prefix).first == self.first
    }

    pub(crate) fn is_ipv4(&self) -> bool {
        self.first.is_ipv4()
    }

    #[must_use]
    pub fn overlaps(&self, other: &Self) -> bool {
        self.contains(other.first) || other.contains(self.first)
    }
}

impl fmt::Display for AddressRange {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        write!(f, "{}/{}", self.first, self.prefix)
    }
}

#[derive(Debug, Clone, PartialEq, Eq)]
pub struct AddressRangeError {
    reason: String,
}

impl fmt::Display for AddressRangeError {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        f.write_str(&self.reason)
    }
}

impl std::error::Error for AddressRangeError {}

impl FromStr for AddressRange {
    type Err = AddressRangeError;

    fn from_str(text: &str) -> Result<Self, Self::Err> {
        let malformed = || AddressRangeError {
            reason: format!("{text:?} is not a range of addresses such as 10.20.0.0/16"),
        };
        let (ip, prefix) = text.split_once('/').ok_or_else(malformed)?;
        let ip: IpAddr = ip.parse().map_err(|_| malformed())?;
        let prefix: u8 = prefix.parse().map_err(|_| malformed())?;
        if prefix > longest_prefix(ip) {
            return Err(malformed());
        }
        let range = Self::around(ip, prefix);
        if range.first != ip {
            return Err(AddressRangeError {
                reason: format!("{text:?} does not start a range of addresses: write {range}"),
            });
        }
        Ok(range)
    }
}

fn longest_prefix(ip: IpAddr) -> u8 {
    match ip {
        IpAddr::V4(_) => 32,
        IpAddr::V6(_) => 128,
    }
}

#[derive(Debug, Clone, PartialEq, Eq, PartialOrd, Ord)]
pub struct InterfacePattern(String);

impl InterfacePattern {
    #[must_use]
    pub fn matches(&self, name: &str) -> bool {
        let mut parts = self.0.split('*');
        let first = parts.next().unwrap_or_default();
        let Some(mut rest) = name.strip_prefix(first) else {
            return false;
        };
        let Some(last) = parts.next_back() else {
            return rest.is_empty();
        };
        for part in parts {
            let Some((_, after)) = rest.split_once(part) else {
                return false;
            };
            rest = after;
        }
        rest.ends_with(last)
    }

    fn names(&self, name: &str) -> bool {
        self.0 == name
    }
}

impl fmt::Display for InterfacePattern {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        f.write_str(&self.0)
    }
}

#[derive(Debug, Clone, PartialEq, Eq)]
pub struct InterfacePatternError {
    text: String,
}

impl fmt::Display for InterfacePatternError {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        write!(
            f,
            "{:?} cannot name an interface: a name has 1 to {LONGEST_INTERFACE_NAME} bytes, no \
             space, / or :, and * stands for any part of it",
            self.text
        )
    }
}

impl std::error::Error for InterfacePatternError {}

impl FromStr for InterfacePattern {
    type Err = InterfacePatternError;

    fn from_str(text: &str) -> Result<Self, Self::Err> {
        let fixed = text.bytes().filter(|byte| *byte != b'*').count();
        let no_name = |c: char| {
            c.is_whitespace() || c.is_control() || matches!(c, '/' | ':' | '?' | '[' | ']' | ',')
        };
        if text.is_empty() || fixed > LONGEST_INTERFACE_NAME || text.contains(no_name) {
            return Err(InterfacePatternError {
                text: text.to_owned(),
            });
        }
        Ok(Self(text.to_owned()))
    }
}

#[derive(Debug, Clone, PartialEq, Eq)]
pub struct Attachment {
    pub interface: Interface,
    pub network: NetworkName,
    pub link_local: Option<Ipv6Addr>,
    pub routable: Vec<IpAddr>,
}

impl Attachment {
    fn new(
        interface: &Interface,
        network: NetworkName,
        belongs: impl Fn(IpAddr) -> bool,
    ) -> Option<Self> {
        let link_local = interface
            .addresses
            .iter()
            .filter_map(|held| match held.ip {
                IpAddr::V6(ip) if ip.is_unicast_link_local() => Some(ip),
                _ => None,
            })
            .min();
        let mut routable: Vec<IpAddr> = interface
            .addresses
            .iter()
            .map(|held| held.ip)
            .filter(|ip| is_routable(*ip, interface.loopback) && belongs(*ip))
            .collect();
        routable.sort_unstable();
        routable.dedup();
        routable.truncate(MOST_ROUTABLE);
        (link_local.is_some() || !routable.is_empty()).then(|| Self {
            interface: interface.clone(),
            network,
            link_local,
            routable,
        })
    }
}

fn is_routable(ip: IpAddr, on_loopback: bool) -> bool {
    let link_local = match ip {
        IpAddr::V4(ip) => ip.is_link_local(),
        IpAddr::V6(ip) => ip.is_unicast_link_local(),
    };
    !link_local && !ip.is_unspecified() && !ip.is_multicast() && (on_loopback || !ip.is_loopback())
}

#[derive(Debug, Clone, PartialEq, Eq)]
pub struct Conflict {
    pub interface: String,
    pub networks: (NetworkName, NetworkName),
}

impl fmt::Display for Conflict {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        let (one, other) = self.networks;
        write!(
            f,
            "the interface {} is on two networks, {one} and {other}: an interface belongs to one, \
             so narrow the interfaces or the addresses of either",
            self.interface
        )
    }
}

#[derive(Debug, Clone, Default, PartialEq, Eq)]
pub struct Matched {
    pub attachments: BTreeMap<AttachmentId, Attachment>,
    pub conflicts: Vec<Conflict>,
}

#[must_use]
pub fn attach(networks: &[Network], interfaces: &[Interface]) -> Matched {
    let mut matched = Matched::default();
    for interface in by_index(interfaces.iter().cloned()).values() {
        let mut on = networks
            .iter()
            .filter_map(|network| Some((network, claim(network, interface)?)));
        let Some((network, claimed)) = on.next() else {
            continue;
        };
        if let Some((other, _)) = on.next() {
            matched.conflicts.push(Conflict {
                interface: interface.name.clone(),
                networks: (network.name, other.name),
            });
            continue;
        }
        let attachment = Attachment::new(interface, network.name, |ip| match claimed {
            Claim::Interface => true,
            Claim::Addresses => in_ranges(network, ip),
        });
        if let Some(attachment) = attachment {
            matched
                .attachments
                .insert(AttachmentId::from_raw(interface.index), attachment);
        }
    }
    matched
}

#[derive(Debug, Clone, Copy)]
enum Claim {
    Interface,
    Addresses,
}

fn claim(network: &Network, interface: &Interface) -> Option<Claim> {
    let named = network.interfaces.iter().any(|pattern| {
        if interface.loopback {
            pattern.names(&interface.name)
        } else {
            pattern.matches(&interface.name)
        }
    });
    let holds = || {
        !interface.loopback
            && interface
                .addresses
                .iter()
                .any(|held| in_ranges(network, held.ip))
    };
    if named {
        Some(Claim::Interface)
    } else if holds() {
        Some(Claim::Addresses)
    } else {
        None
    }
}

fn in_ranges(network: &Network, ip: IpAddr) -> bool {
    network.addresses.iter().any(|range| range.contains(ip))
}

#[must_use]
pub(crate) fn attach_any(interfaces: &[Interface]) -> BTreeMap<AttachmentId, Attachment> {
    by_index(interfaces.iter().cloned())
        .values()
        .filter(|interface| !interface.loopback && interface.multicast)
        .filter_map(|interface| {
            let attachment = Attachment::new(interface, NetworkName::DEFAULT, |_| false)?;
            Some((AttachmentId::from_raw(interface.index), attachment))
        })
        .collect()
}

fn by_index(entries: impl IntoIterator<Item = Interface>) -> BTreeMap<u32, Interface> {
    let mut interfaces: BTreeMap<u32, Interface> = BTreeMap::new();
    for entry in entries {
        match interfaces.entry(entry.index) {
            Entry::Vacant(free) => {
                free.insert(entry);
            }
            Entry::Occupied(held) => {
                let interface = held.into_mut();
                interface.addresses.extend(entry.addresses);
                if is_label_of(&interface.name, &entry.name) {
                    interface.name = entry.name;
                }
            }
        }
    }
    interfaces
}

fn is_label_of(label: &str, name: &str) -> bool {
    label.len() > name.len() && label.starts_with(name)
}

pub(crate) fn of_this_host() -> std::io::Result<Vec<Interface>> {
    let entries = getifaddrs()?.filter_map(|entry| {
        if !entry.flags.contains(InterfaceFlags::IFF_UP) {
            return None;
        }
        let ip = entry.address.as_ref().and_then(ip_of)?;
        let index = if_nametoindex(entry.interface_name.as_str()).ok()?;
        let prefix = entry
            .netmask
            .as_ref()
            .and_then(ip_of)
            .map_or_else(|| longest_prefix(ip), prefix_of);
        Some(Interface {
            index,
            name: if_indextoname(index).ok()?.into_string().ok()?,
            loopback: entry.flags.contains(InterfaceFlags::IFF_LOOPBACK),
            multicast: entry.flags.contains(InterfaceFlags::IFF_MULTICAST),
            addresses: vec![InterfaceAddress { ip, prefix }],
        })
    });
    Ok(by_index(entries).into_values().collect())
}

fn ip_of(address: &SockaddrStorage) -> Option<IpAddr> {
    let v4 = || address.as_sockaddr_in().map(|v4| IpAddr::V4(v4.ip()));
    let v6 = |v6: &nix::sys::socket::SockaddrIn6| IpAddr::V6(without_embedded_scope(v6.ip()));
    address.as_sockaddr_in6().map(v6).or_else(v4)
}

fn prefix_of(netmask: IpAddr) -> u8 {
    let ones = match netmask {
        IpAddr::V4(mask) => mask.to_bits().count_ones(),
        IpAddr::V6(mask) => mask.to_bits().count_ones(),
    };
    u8::try_from(ones).unwrap_or(u8::MAX)
}

pub(crate) fn without_embedded_scope(ip: Ipv6Addr) -> Ipv6Addr {
    const SECOND_SEGMENT: u128 = 0xffff << 96;
    let bits = ip.to_bits();
    let link_scoped_multicast = (bits >> 112) & 0xff0f == 0xff02;
    if ip.is_unicast_link_local() || link_scoped_multicast {
        Ipv6Addr::from_bits(bits & !SECOND_SEGMENT)
    } else {
        ip
    }
}

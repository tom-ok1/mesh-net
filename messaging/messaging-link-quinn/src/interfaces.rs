use std::collections::btree_map::Entry;
use std::collections::{BTreeMap, BTreeSet};
use std::fmt;
use std::net::{IpAddr, Ipv6Addr, SocketAddr};
use std::str::FromStr;

use messaging_link::{AttachmentId, ExtraCost};
use nix::ifaddrs::getifaddrs;
use nix::net::if_::{InterfaceFlags, if_indextoname, if_nametoindex};
use nix::sys::socket::SockaddrStorage;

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
    pub(crate) fn is_on_link_with(self, ip: IpAddr) -> bool {
        shared_bits(self.ip, ip).is_some_and(|shared| shared >= self.prefix.into())
    }
}

pub(crate) fn shared_bits(one: IpAddr, other: IpAddr) -> Option<u32> {
    match (one, other) {
        (IpAddr::V4(one), IpAddr::V4(other)) => {
            Some((one.to_bits() ^ other.to_bits()).leading_zeros())
        }
        (IpAddr::V6(one), IpAddr::V6(other)) => {
            Some((one.to_bits() ^ other.to_bits()).leading_zeros())
        }
        _ => None,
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
    why: Unnameable,
}

#[derive(Debug, Clone, PartialEq, Eq)]
enum Unnameable {
    Empty,
    TooLong(usize),
    Has(BTreeSet<char>),
}

impl Unnameable {
    fn of(text: &str) -> Option<Self> {
        let no_name = |c: &char| {
            c.is_whitespace() || c.is_control() || matches!(c, '/' | ':' | '?' | '[' | ']' | ',')
        };
        let refused: BTreeSet<char> = text.chars().filter(no_name).collect();
        let fixed = text.bytes().filter(|byte| *byte != b'*').count();
        if text.is_empty() {
            Some(Self::Empty)
        } else if !refused.is_empty() {
            Some(Self::Has(refused))
        } else if fixed > LONGEST_INTERFACE_NAME {
            Some(Self::TooLong(fixed))
        } else {
            None
        }
    }
}

impl fmt::Display for Unnameable {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        match self {
            Self::Empty => f.write_str("it is empty"),
            Self::TooLong(bytes) => write!(
                f,
                "it has {bytes} bytes beside *, and a name has {LONGEST_INTERFACE_NAME} at most"
            ),
            Self::Has(refused) => {
                let refused: Vec<_> = refused.iter().map(|c| format!("{c:?}")).collect();
                write!(f, "no name has {} in it", refused.join(" or "))
            }
        }
    }
}

impl fmt::Display for InterfacePatternError {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        write!(
            f,
            "{:?} cannot name an interface: {}; * stands for any part of a name",
            self.text, self.why
        )
    }
}

impl std::error::Error for InterfacePatternError {}

impl FromStr for InterfacePattern {
    type Err = InterfacePatternError;

    fn from_str(text: &str) -> Result<Self, Self::Err> {
        let text = text.to_owned();
        match Unnameable::of(&text) {
            Some(why) => Err(InterfacePatternError { text, why }),
            None => Ok(Self(text)),
        }
    }
}

#[derive(Debug, Clone, PartialEq, Eq)]
pub struct InterfaceRule {
    pub pattern: InterfacePattern,
    pub used: bool,
    pub extra_cost: ExtraCost,
}

impl InterfaceRule {
    #[must_use]
    pub fn new(pattern: InterfacePattern) -> Self {
        Self {
            pattern,
            used: true,
            extra_cost: ExtraCost::default(),
        }
    }
}

#[derive(Debug, Clone, PartialEq, Eq)]
pub struct Attachment {
    pub interface: Interface,
    pub link_local: Option<Ipv6Addr>,
    pub routable: Vec<IpAddr>,
    pub announced: bool,
    pub extra_cost: ExtraCost,
}

impl Attachment {
    fn new(
        interface: Interface,
        rule: Option<&InterfaceRule>,
        listen: SocketAddr,
        in_use: &[IpAddr],
    ) -> Option<Self> {
        let held = || {
            let held = interface.addresses.iter().map(|held| held.ip);
            held.filter(|ip| is_listened_on(*ip, interface.index, listen))
        };
        let link_local = held()
            .filter_map(|ip| match ip {
                IpAddr::V6(ip) if ip.is_unicast_link_local() => Some(ip),
                _ => None,
            })
            .min_by_key(|ip| (!in_use.contains(&IpAddr::V6(*ip)), *ip));
        let mut routable: Vec<IpAddr> = held()
            .filter(|ip| is_routable(*ip, interface.loopback))
            .collect();
        routable.sort_unstable();
        routable.dedup();
        routable.sort_by_key(|ip| !in_use.contains(ip));
        routable.truncate(MOST_ROUTABLE);
        routable.sort_unstable();
        let named = rule.is_some_and(|rule| rule.pattern.names(&interface.name));
        (link_local.is_some() || !routable.is_empty()).then(|| Self {
            announced: named || !interface.loopback,
            extra_cost: rule.map(|rule| rule.extra_cost).unwrap_or_default(),
            interface,
            link_local,
            routable,
        })
    }
}

fn is_listened_on(ip: IpAddr, index: u32, listen: SocketAddr) -> bool {
    if listen.ip().is_unspecified() {
        return listen.is_ipv6() || ip.is_ipv4();
    }
    let elsewhere = matches!(listen, SocketAddr::V6(v6) if ![0, index].contains(&v6.scope_id()));
    ip == listen.ip() && !elsewhere
}

fn is_routable(ip: IpAddr, on_loopback: bool) -> bool {
    let link_local = match ip {
        IpAddr::V4(ip) => ip.is_link_local(),
        IpAddr::V6(ip) => ip.is_unicast_link_local(),
    };
    !link_local && !ip.is_unspecified() && !ip.is_multicast() && (on_loopback || !ip.is_loopback())
}

pub(crate) fn canonical(addr: SocketAddr) -> SocketAddr {
    match addr.ip().to_canonical() {
        IpAddr::V4(ip) => SocketAddr::from((ip, addr.port())),
        IpAddr::V6(_) => addr,
    }
}

#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub struct Unheld(IpAddr);

impl Unheld {
    #[must_use]
    pub fn on(listen: SocketAddr, attached: usize) -> Option<Self> {
        let ip = canonical(listen).ip();
        (attached == 0 && !ip.is_unspecified()).then_some(Self(ip))
    }
}

impl fmt::Display for Unheld {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        write!(
            f,
            "no interface this node uses holds the address {}",
            self.0
        )
    }
}

#[must_use]
pub fn attach(
    rules: &[InterfaceRule],
    interfaces: &[Interface],
    listen: SocketAddr,
) -> BTreeMap<AttachmentId, Attachment> {
    attach_keeping(&BTreeMap::new(), rules, interfaces, listen)
}

pub(crate) fn attach_keeping(
    in_use: &BTreeMap<AttachmentId, Vec<IpAddr>>,
    rules: &[InterfaceRule],
    interfaces: &[Interface],
    listen: SocketAddr,
) -> BTreeMap<AttachmentId, Attachment> {
    let listen = canonical(listen);
    by_index(interfaces.iter().cloned())
        .into_iter()
        .filter_map(|(index, interface)| {
            let rule = rules
                .iter()
                .find(|rule| rule.pattern.matches(&interface.name));
            if rule.is_some_and(|rule| !rule.used) {
                return None;
            }
            let id = AttachmentId::from_raw(index);
            let in_use = in_use.get(&id).map_or(&[][..], Vec::as_slice);
            Some((id, Attachment::new(interface, rule, listen, in_use)?))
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

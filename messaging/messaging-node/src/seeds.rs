use std::fmt;
use std::net::{IpAddr, SocketAddr};

pub(crate) fn dialable(seeds: &[SocketAddr], listen: SocketAddr) -> Result<(), UndialableSeed> {
    let refused = seeds.iter().find_map(|seed| {
        Some(UndialableSeed {
            seed: *seed,
            why: undialable(seed, listen)?,
        })
    });
    refused.map_or(Ok(()), Err)
}

fn undialable(seed: &SocketAddr, listen: SocketAddr) -> Option<&'static str> {
    let (ip, listen) = (seed.ip().to_canonical(), listen.ip().to_canonical());
    let many_or_none = match ip {
        IpAddr::V4(ip) => ip.is_unspecified() || ip.is_multicast() || ip.is_broadcast(),
        IpAddr::V6(ip) => ip.is_unspecified() || ip.is_multicast(),
    };
    if seed.port() == 0 {
        Some("has no port")
    } else if many_or_none {
        Some("is no address of a node")
    } else if ip.is_ipv6() && listen.is_ipv4() {
        Some("is an IPv6 address, and the node listens on IPv4 alone")
    } else if ip.is_ipv4() && listen.is_ipv6() && !listen.is_unspecified() {
        Some("is an IPv4 address, and the node listens on one IPv6 address alone")
    } else if !listen.is_unspecified() && is_link_local(ip) != is_link_local(listen) {
        Some(if is_link_local(ip) {
            "is a link-local address, and the node listens on one address that is not"
        } else {
            "is no link-local address, and the node listens on one that is"
        })
    } else {
        None
    }
}

fn is_link_local(ip: IpAddr) -> bool {
    matches!(ip, IpAddr::V6(ip) if ip.is_unicast_link_local())
}

#[derive(Debug, Clone, PartialEq, Eq)]
pub struct UndialableSeed {
    seed: SocketAddr,
    why: &'static str,
}

impl fmt::Display for UndialableSeed {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        write!(f, "the seed {} {}", self.seed, self.why)
    }
}

impl std::error::Error for UndialableSeed {}

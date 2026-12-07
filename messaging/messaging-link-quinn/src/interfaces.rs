use std::collections::BTreeMap;
use std::net::Ipv6Addr;

use messaging_link::Preference;
use nix::ifaddrs::getifaddrs;
use nix::net::if_::{InterfaceFlags, if_indextoname, if_nametoindex};

use crate::beacon::InterfaceSelection;

pub(crate) fn usable(selection: &InterfaceSelection) -> nix::Result<BTreeMap<u32, Ipv6Addr>> {
    let mut found: BTreeMap<u32, Ipv6Addr> = BTreeMap::new();
    for entry in getifaddrs()? {
        let selected = match selection {
            InterfaceSelection::All => !entry.flags.contains(InterfaceFlags::IFF_LOOPBACK),
            InterfaceSelection::Named(names) => names.contains(&entry.interface_name),
        };
        if !selected
            || !entry
                .flags
                .contains(InterfaceFlags::IFF_UP | InterfaceFlags::IFF_MULTICAST)
        {
            continue;
        }
        let Some(ip) = entry
            .address
            .as_ref()
            .and_then(|address| address.as_sockaddr_in6())
            .map(|address| without_embedded_scope(address.ip()))
        else {
            continue;
        };
        if !ip.is_unicast_link_local() {
            continue;
        }
        let Ok(index) = if_nametoindex(entry.interface_name.as_str()) else {
            continue;
        };
        found
            .entry(index)
            .and_modify(|lowest| *lowest = (*lowest).min(ip))
            .or_insert(ip);
    }
    Ok(found)
}

pub(crate) fn preference(table: &BTreeMap<String, Preference>, index: u32) -> Preference {
    if_indextoname(index)
        .ok()
        .and_then(|name| table.get(name.to_str().ok()?).copied())
        .unwrap_or_default()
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

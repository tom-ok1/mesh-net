//! Which interface is on which network, worked out from a list of interfaces that is
//! made up here, and which lists of networks are refused.

use std::net::IpAddr;

use messaging_link::{AttachmentId, NetworkName};
use messaging_link_quinn::{
    AddressRange, Interface, InterfaceAddress, InterfacePattern, Matched, Network, attach,
    validate_networks,
};

type TestResult<T = ()> = Result<T, Box<dyn std::error::Error>>;

fn interface(index: u32, name: &str, held: &[&str]) -> TestResult<Interface> {
    let addresses = held
        .iter()
        .map(|held| {
            let (ip, prefix) = held.split_once('/').ok_or("no prefix")?;
            Ok(InterfaceAddress {
                ip: ip.parse()?,
                prefix: prefix.parse()?,
            })
        })
        .collect::<TestResult<_>>()?;
    Ok(Interface {
        index,
        name: name.to_owned(),
        loopback: name.starts_with("lo"),
        multicast: true,
        addresses,
    })
}

fn network(name: &str, interfaces: &[&str], addresses: &[&str]) -> TestResult<Network> {
    let mut network = Network::new(NetworkName::new(name)?);
    network.interfaces = interfaces
        .iter()
        .map(|pattern| pattern.parse())
        .collect::<Result<_, _>>()?;
    network.addresses = addresses
        .iter()
        .map(|range| range.parse())
        .collect::<Result<_, _>>()?;
    Ok(network)
}

/// Each attachment as its number, its network, its link-local address and its others.
fn on(matched: &Matched) -> Vec<(u32, String, Option<String>, Vec<String>)> {
    matched
        .attachments
        .iter()
        .map(|(id, on)| {
            assert_eq!(*id, AttachmentId::from_raw(on.interface.index));
            (
                id.as_raw(),
                on.network.to_string(),
                on.link_local.map(|ip| ip.to_string()),
                on.routable.iter().map(IpAddr::to_string).collect(),
            )
        })
        .collect()
}

fn row(
    index: u32,
    network: &str,
    link_local: Option<&str>,
    routable: &[&str],
) -> (u32, String, Option<String>, Vec<String>) {
    (
        index,
        network.to_owned(),
        link_local.map(str::to_owned),
        routable.iter().map(|ip| (*ip).to_owned()).collect(),
    )
}

#[test]
fn an_interface_is_on_the_network_whose_pattern_names_it_or_whose_range_holds_an_address()
-> TestResult {
    let networks = [
        network("radio", &["wlan*", "wlp*s0"], &[])?,
        network("wan-a", &[], &["10.20.0.0/16", "fd00:20::/32"])?,
    ];
    let interfaces = [
        interface(1, "lo", &["127.0.0.1/8", "::1/128"])?,
        interface(
            2,
            "wlan0",
            &["192.168.7.2/24", "fe80::2/64", "2001:db8::2/64"],
        )?,
        interface(3, "wlp3s0", &["fe80::3/64"])?,
        interface(4, "wlp3s1", &["fe80::4/64"])?,
        interface(5, "wwan0", &["10.20.3.4/30"])?,
        interface(6, "usb0", &["fd00:20::6/64", "fe80::6/64"])?,
        interface(7, "eth0", &["10.21.0.7/16", "fe80::7/64"])?,
    ];
    let matched = attach(&networks, &interfaces);
    assert_eq!(
        on(&matched),
        [
            row(2, "radio", Some("fe80::2"), &["192.168.7.2", "2001:db8::2"]),
            row(3, "radio", Some("fe80::3"), &[]),
            row(5, "wan-a", None, &["10.20.3.4"]),
            row(6, "wan-a", Some("fe80::6"), &["fd00:20::6"]),
        ]
    );
    assert!(matched.conflicts.is_empty(), "{:?}", matched.conflicts);
    Ok(())
}

/// An interface found by one address may hold others of networks nobody listed: a peer
/// told of those would dial into the wrong one.
#[test]
fn an_interface_found_by_an_address_is_reached_only_at_addresses_of_its_network() -> TestResult {
    let ranges = &["10.20.0.0/16"];
    let held = &["10.20.0.5/16", "192.168.1.5/24", "fd00::5/64"];
    let by_address = attach(
        &[network("wan-a", &[], ranges)?],
        &[interface(2, "eth0", held)?],
    );
    assert_eq!(on(&by_address), [row(2, "wan-a", None, &["10.20.0.5"])]);
    let by_name = attach(
        &[network("wan-a", &["eth0"], ranges)?],
        &[interface(2, "eth0", held)?],
    );
    assert_eq!(
        on(&by_name),
        [row(
            2,
            "wan-a",
            None,
            &["10.20.0.5", "192.168.1.5", "fd00::5"]
        )]
    );
    Ok(())
}

#[test]
fn an_interface_on_two_networks_is_on_neither_and_the_conflict_names_both() -> TestResult {
    let networks = [
        network("radio", &["wlan*"], &[])?,
        network("wan-a", &[], &["10.20.0.0/16"])?,
    ];
    let interfaces = [
        interface(2, "wlan0", &["10.20.0.5/16"])?,
        interface(3, "wlan1", &["192.168.0.5/16"])?,
    ];
    let matched = attach(&networks, &interfaces);
    assert_eq!(on(&matched), [row(3, "radio", None, &["192.168.0.5"])]);
    let said: Vec<String> = matched.conflicts.iter().map(ToString::to_string).collect();
    let [said] = said.as_slice() else {
        return Err(format!("{said:?}").into());
    };
    for name in ["wlan0", "radio", "wan-a"] {
        assert!(said.contains(name), "{said}");
    }
    Ok(())
}

#[test]
fn a_network_without_a_matching_interface_is_dormant() -> TestResult {
    let networks = [network("sat", &["ppp*"], &["100.64.0.0/10"])?];
    let interfaces = [interface(2, "eth0", &["10.0.0.1/8", "fe80::1/64"])?];
    assert_eq!(attach(&networks, &interfaces), Matched::default());
    Ok(())
}

/// Every host has 127.0.0.1, so a pattern of any name or a wide range would put every
/// node on a network of its own machine.
#[test]
fn loopback_is_on_a_network_only_when_it_is_named_in_full() -> TestResult {
    let lo = [interface(
        1,
        "lo",
        &["127.0.0.1/8", "::1/128", "fe80::1/64"],
    )?];
    for (patterns, ranges) in [(&["*", "l*"][..], &[][..]), (&[], &["0.0.0.0/0"])] {
        let matched = attach(&[network("any", patterns, ranges)?], &lo);
        assert_eq!(matched, Matched::default(), "{patterns:?} {ranges:?}");
    }
    let named = attach(&[network("host", &["lo"], &[])?], &lo);
    assert_eq!(
        on(&named),
        [row(1, "host", Some("fe80::1"), &["127.0.0.1", "::1"])]
    );
    Ok(())
}

#[test]
fn an_address_no_other_node_can_dial_is_never_listed() -> TestResult {
    let held = &[
        "169.254.7.7/16",
        "127.0.0.9/8",
        "0.0.0.0/32",
        "fe80::9/64",
        "fe80::8/64",
        "10.0.0.9/8",
    ];
    let matched = attach(
        &[network("wire", &["eth0"], &[])?],
        &[interface(2, "eth0", held)?],
    );
    assert_eq!(
        on(&matched),
        [row(2, "wire", Some("fe80::8"), &["10.0.0.9"])],
        "the lowest link-local address, and the addresses that are routed"
    );
    let nothing = attach(
        &[network("wire", &["eth0"], &[])?],
        &[interface(2, "eth0", &["169.254.7.7/16"])?],
    );
    assert_eq!(nothing, Matched::default());
    Ok(())
}

/// An announcement and a statement carry at most eight addresses, and one that holds
/// more is dropped whole.
#[test]
fn an_interface_with_many_addresses_lists_no_more_than_an_announcement_holds() -> TestResult {
    let held: Vec<String> = (1..=20)
        .map(|host| format!("2001:db8::{host:x}/64"))
        .chain(["fe80::1/64".to_owned()])
        .collect();
    let held: Vec<&str> = held.iter().map(String::as_str).collect();
    let matched = attach(
        &[network("wire", &["eth0"], &[])?],
        &[interface(2, "eth0", &held)?],
    );
    let on = on(&matched);
    let [(_, _, Some(_), routable)] = on.as_slice() else {
        return Err(format!("{on:?}").into());
    };
    assert_eq!(routable.len(), 7);
    Ok(())
}

#[test]
fn a_pattern_matches_whole_names_and_its_star_any_part_of_one() -> TestResult {
    for (pattern, names, others) in [
        (
            "eth0",
            &["eth0"][..],
            &["eth", "eth00", "veth0", "eth0.1"][..],
        ),
        ("wlan*", &["wlan", "wlan0", "wlan0.7"], &["wla", "0wlan0"]),
        ("*0", &["0", "eth0"], &["eth1", "0a"]),
        ("wl*s*", &["wlp3s0", "wls"], &["wlp3", "swl"]),
        ("ab*ba", &["abba", "abxba"], &["aba", "ab"]),
        ("*", &["eth0"], &[]),
    ] {
        let pattern: InterfacePattern = pattern.parse()?;
        for name in names {
            assert!(pattern.matches(name), "{pattern} and {name}");
        }
        for name in others {
            assert!(!pattern.matches(name), "{pattern} and {name}");
        }
    }
    Ok(())
}

#[test]
fn a_pattern_no_interface_can_have_is_refused() {
    for text in [
        "",
        "eth0 ",
        "en0:1",
        "wl/an0",
        "eth?",
        "eth[01]",
        "eth0,eth1",
        "sixteen_bytes_00",
    ] {
        let refused = text.parse::<InterfacePattern>();
        let said = refused.err().map(|e| e.to_string()).unwrap_or_default();
        assert!(said.contains(&format!("{text:?}")), "{text:?}: {said}");
    }
    assert!("fifteen_bytes_0*".parse::<InterfacePattern>().is_ok());
}

#[test]
fn a_range_that_is_none_is_refused_and_one_with_host_bits_says_what_was_meant() -> TestResult {
    for text in [
        "",
        "10.20.0.0",
        "10.20.0.0/33",
        "fd00::/129",
        "10.20/16",
        "radio/8",
        "10.20.0.0/-1",
    ] {
        assert!(text.parse::<AddressRange>().is_err(), "{text:?}");
    }
    let refused = "10.20.3.4/16".parse::<AddressRange>();
    let said = refused.err().ok_or("taken")?.to_string();
    assert!(said.contains("10.20.0.0/16"), "{said}");
    let any: AddressRange = "0.0.0.0/0".parse()?;
    assert!(any.contains("203.0.113.9".parse()?) && !any.contains("::1".parse()?));
    let one: AddressRange = "10.0.0.1/32".parse()?;
    assert!(one.contains("10.0.0.1".parse()?) && !one.contains("10.0.0.2".parse()?));
    Ok(())
}

/// Such a network is found by an address the node opens no socket on.
#[test]
fn a_network_of_ipv6_addresses_alone_is_refused_where_the_node_listens_on_ipv4() -> TestResult {
    let (both, ipv4) = ("[::]:7300".parse()?, "0.0.0.0:7300".parse()?);
    let only = [network("wan", &[], &["fd00::/8", "2001:db8::/32"])?];
    validate_networks(&only, both)?;
    let refused = validate_networks(&only, ipv4).err().ok_or("taken")?;
    let refused = refused.to_string();
    for needle in ["network wan ", "0.0.0.0:7300", "[::]:7300"] {
        assert!(refused.contains(needle), "{needle}: {refused}");
    }
    for reachable in [
        network("wan", &[], &["fd00::/8", "10.0.0.0/8"])?,
        network("wan", &["wwan0"], &["fd00::/8"])?,
    ] {
        validate_networks(&[reachable], ipv4)?;
    }
    Ok(())
}

#[test]
fn a_list_of_networks_that_cannot_be_told_apart_is_refused_with_the_reason() -> TestResult {
    let every_address = "[::]:7300".parse()?;
    let many = |count: u16| -> TestResult<Vec<Network>> {
        (0..count)
            .map(|i| network(&format!("n{i}"), &[&format!("eth{i}")], &[]))
            .collect()
    };
    validate_networks(&many(16)?, every_address)?;
    for (networks, needles) in [
        (vec![], &["empty"][..]),
        (many(17)?, &["17 networks", "at most 16"]),
        (
            vec![
                network("radio", &["wlan0"], &[])?,
                network("radio", &["wlan1"], &[])?,
            ],
            &["two networks are named radio"],
        ),
        (
            vec![network("radio", &[], &[])?],
            &["radio", "neither interfaces nor addresses"],
        ),
        (
            vec![
                network("radio", &["wlan*", "wlp*"], &[])?,
                network("wire", &["eth*", "wlp*"], &[])?,
            ],
            &["wlp*", "radio", "wire"],
        ),
        (
            vec![
                network("wan-a", &[], &["10.0.0.0/8"])?,
                network("wan-b", &[], &["10.20.0.0/16"])?,
            ],
            &["10.0.0.0/8", "10.20.0.0/16", "wan-a", "wan-b"],
        ),
    ] {
        let refused = validate_networks(&networks, every_address);
        let said = refused
            .err()
            .ok_or_else(|| format!("{networks:?}"))?
            .to_string();
        for needle in needles {
            assert!(said.contains(needle), "{needle}: {said}");
        }
    }
    let apart = [
        network("radio", &["wlan*"], &["10.0.0.0/16"])?,
        network("wire", &["eth*"], &["10.1.0.0/16", "fd00::/8"])?,
    ];
    validate_networks(&apart, every_address)?;
    let refused = validate_networks(&apart, "10.0.0.7:7300".parse()?);
    let said = refused.err().ok_or("taken")?.to_string();
    assert!(said.contains("[::]:7300"), "{said}");
    Ok(())
}

/// What the system lists for eth0 with a second address under a label (`ip addr add
/// 10.9.0.1/24 dev eth0 label eth0:1`): two names, one number. In either order it is eth0,
/// with every address it holds.
#[test]
fn an_address_under_a_label_is_one_more_of_its_interface() -> TestResult {
    let mut held = [
        interface(2, "eth0", &["fe80::7/64", "10.0.0.7/24"])?,
        interface(2, "eth0:1", &["10.9.0.1/24"])?,
    ];
    for _ in 0..2 {
        for pattern in ["eth*", "eth0"] {
            let matched = attach(&[network("wire", &[pattern], &[])?], &held);
            assert_eq!(
                on(&matched),
                [row(2, "wire", Some("fe80::7"), &["10.0.0.7", "10.9.0.1"])],
                "{pattern}"
            );
            let names: Vec<_> = matched
                .attachments
                .values()
                .map(|on| on.interface.name.as_str())
                .collect();
            assert_eq!(names, ["eth0"]);
        }
        held.reverse();
    }
    Ok(())
}

#[test]
fn an_address_under_a_label_of_another_network_is_a_conflict() -> TestResult {
    let held = [
        interface(2, "eth0", &["fe80::7/64", "10.0.0.7/24"])?,
        interface(2, "eth0:1", &["10.9.0.1/24"])?,
    ];
    let networks = [
        network("wire", &["eth0"], &[])?,
        network("wan", &[], &["10.9.0.0/16"])?,
    ];
    let matched = attach(&networks, &held);
    assert_eq!(on(&matched), []);
    let said: Vec<_> = matched.conflicts.iter().map(ToString::to_string).collect();
    let [said] = said.as_slice() else {
        return Err(format!("{said:?}").into());
    };
    for needle in ["interface eth0 ", "wire", "wan"] {
        assert!(said.contains(needle), "{needle}: {said}");
    }
    Ok(())
}

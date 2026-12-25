//! Which interface is an attachment and at which addresses, worked out from rules and a
//! list of interfaces that is made up here.

use std::collections::BTreeMap;
use std::net::IpAddr;

use messaging_link::{AttachmentId, ExtraCost};
use messaging_link_quinn::{
    Attachment, Interface, InterfaceAddress, InterfacePattern, InterfaceRule, attach,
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

fn rule(pattern: &str, used: bool, extra_cost: u16) -> TestResult<InterfaceRule> {
    let mut rule = InterfaceRule::new(pattern.parse()?);
    rule.used = used;
    rule.extra_cost = ExtraCost::new(extra_cost)?;
    Ok(rule)
}

type Attached = BTreeMap<AttachmentId, Attachment>;

/// The attachments of a node that listens on every address.
fn everywhere(rules: &[InterfaceRule], interfaces: &[Interface]) -> TestResult<Attached> {
    Ok(attach(rules, interfaces, "[::]:7300".parse()?))
}

type Row = (u32, u16, Option<String>, Vec<String>);

/// Each attachment as its number, its extra cost, its link-local address and its others.
fn on(attached: &Attached) -> Vec<Row> {
    attached
        .iter()
        .map(|(id, on)| {
            assert_eq!(*id, AttachmentId::from_raw(on.interface.index));
            (
                id.as_raw(),
                on.extra_cost.as_raw(),
                on.link_local.map(|ip| ip.to_string()),
                on.routable.iter().map(IpAddr::to_string).collect(),
            )
        })
        .collect()
}

fn row(index: u32, extra_cost: u16, link_local: Option<&str>, routable: &[&str]) -> Row {
    (
        index,
        extra_cost,
        link_local.map(str::to_owned),
        routable.iter().map(|ip| (*ip).to_owned()).collect(),
    )
}

#[test]
fn every_interface_is_used_with_every_address_it_holds_unless_a_rule_leaves_it_out() -> TestResult {
    let rules = [rule("docker*", false, 0)?, rule("wwan*", true, 50)?];
    let interfaces = [
        interface(
            2,
            "wlan0",
            &["192.168.7.2/24", "fe80::2/64", "2001:db8::2/64"],
        )?,
        interface(3, "wlp3s0", &["fe80::3/64"])?,
        interface(4, "docker0", &["172.17.0.1/16", "fe80::4/64"])?,
        interface(5, "wwan0", &["10.20.3.4/30"])?,
        interface(6, "usb0", &["fd00:20::6/64", "fe80::6/64"])?,
    ];
    let attached = everywhere(&rules, &interfaces)?;
    assert_eq!(
        on(&attached),
        [
            row(2, 0, Some("fe80::2"), &["192.168.7.2", "2001:db8::2"]),
            row(3, 0, Some("fe80::3"), &[]),
            row(5, 50, None, &["10.20.3.4"]),
            row(6, 0, Some("fe80::6"), &["fd00:20::6"]),
        ]
    );
    assert!(attached.values().all(|on| on.announced));
    Ok(())
}

#[test]
fn the_first_rule_that_names_an_interface_counts_alone() -> TestResult {
    let interfaces = [
        interface(2, "wlan0", &["10.0.0.2/24"])?,
        interface(3, "wlan1", &["10.0.0.3/24"])?,
        interface(4, "eth0", &["10.0.0.4/24"])?,
    ];
    let (one, all, rest) = (
        rule("wlan0", true, 7)?,
        rule("wlan*", false, 9)?,
        rule("*", true, 20)?,
    );
    for (rules, expected) in [
        (
            [one.clone(), all.clone(), rest.clone()],
            &[(2, 7), (4, 20)][..],
        ),
        ([all.clone(), one.clone(), rest.clone()], &[(4, 20)]),
        ([rest, all, one], &[(2, 20), (3, 20), (4, 20)]),
    ] {
        let attached = everywhere(&rules, &interfaces)?;
        let used: Vec<_> = attached
            .iter()
            .map(|(id, on)| (id.as_raw(), on.extra_cost.as_raw()))
            .collect();
        assert_eq!(used, expected, "{rules:?}");
    }
    Ok(())
}

/// Every host has 127.0.0.1, so a pattern of any name is not meant for it.
#[test]
fn loopback_is_an_attachment_and_announced_only_when_it_is_named_in_full() -> TestResult {
    let lo = [interface(
        1,
        "lo",
        &["127.0.0.1/8", "::1/128", "fe80::1/64"],
    )?];
    let expected = [row(1, 0, Some("fe80::1"), &["127.0.0.1", "::1"])];
    for (patterns, announced) in [
        (&[][..], false),
        (&["*"], false),
        (&["l*"], false),
        (&["l*", "lo"], false),
        (&["lo"], true),
    ] {
        let rules = patterns
            .iter()
            .map(|pattern| rule(pattern, true, 0))
            .collect::<TestResult<Vec<_>>>()?;
        let attached = everywhere(&rules, &lo)?;
        assert_eq!(on(&attached), expected, "{patterns:?}");
        assert!(
            attached.values().all(|on| on.announced == announced),
            "{patterns:?}"
        );
    }
    assert_eq!(everywhere(&[rule("lo", false, 0)?], &lo)?, Attached::new());
    Ok(())
}

#[test]
fn an_attachment_has_only_addresses_the_node_listens_on() -> TestResult {
    let interfaces = [
        interface(2, "eth0", &["10.0.0.2/24", "fe80::9/64", "2001:db8::2/64"])?,
        interface(3, "wlan0", &["fe80::9/64", "2001:db8::3/64"])?,
        interface(4, "usb0", &["10.0.0.4/24"])?,
    ];
    for (listen, expected) in [
        (
            "0.0.0.0:0",
            &[
                row(2, 0, None, &["10.0.0.2"]),
                row(4, 0, None, &["10.0.0.4"]),
            ][..],
        ),
        ("10.0.0.4:0", &[row(4, 0, None, &["10.0.0.4"])]),
        ("[2001:db8::2]:0", &[row(2, 0, None, &["2001:db8::2"])]),
        ("[fe80::9%3]:0", &[row(3, 0, Some("fe80::9"), &[])]),
        ("[::ffff:10.0.0.4]:0", &[row(4, 0, None, &["10.0.0.4"])]),
        (
            "[::ffff:0.0.0.0]:0",
            &[
                row(2, 0, None, &["10.0.0.2"]),
                row(4, 0, None, &["10.0.0.4"]),
            ],
        ),
        ("10.0.0.5:0", &[]),
    ] {
        let attached = attach(&[], &interfaces, listen.parse()?);
        assert_eq!(on(&attached), expected, "{listen}");
    }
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
    let attached = everywhere(&[], &[interface(2, "eth0", held)?])?;
    assert_eq!(
        on(&attached),
        [row(2, 0, Some("fe80::8"), &["10.0.0.9"])],
        "the lowest link-local address, and the addresses that are routed"
    );
    let nothing = everywhere(&[], &[interface(2, "eth0", &["169.254.7.7/16"])?])?;
    assert_eq!(nothing, Attached::new());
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
    let on = on(&everywhere(&[], &[interface(2, "eth0", &held)?])?);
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
    for (text, why) in [
        ("", "it is empty"),
        ("eth0 ", "no name has ' ' in it"),
        ("eth\t0", "no name has '\\t' in it"),
        ("en0:1", "no name has ':' in it"),
        ("wl/an0", "no name has '/' in it"),
        ("eth?", "no name has '?' in it"),
        ("eth[01]", "no name has '[' or ']' in it"),
        ("eth0,eth1,", "no name has ',' in it"),
        (
            "sixteen_bytes_0*0",
            "it has 16 bytes beside *, and a name has 15 at most",
        ),
    ] {
        let refused = text.parse::<InterfacePattern>();
        let said = refused.err().map(|e| e.to_string()).unwrap_or_default();
        assert_eq!(
            said,
            format!("{text:?} cannot name an interface: {why}; * stands for any part of a name")
        );
    }
    assert!("fifteen_bytes_0*".parse::<InterfacePattern>().is_ok());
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
            let attached = everywhere(&[rule(pattern, true, 5)?], &held)?;
            assert_eq!(
                on(&attached),
                [row(2, 5, Some("fe80::7"), &["10.0.0.7", "10.9.0.1"])],
                "{pattern}"
            );
            let names: Vec<_> = attached
                .values()
                .map(|on| on.interface.name.as_str())
                .collect();
            assert_eq!(names, ["eth0"]);
        }
        held.reverse();
    }
    Ok(())
}

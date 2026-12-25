use std::net::{AddrParseError, SocketAddr};
use std::num::NonZeroU64;

use messaging_link::ExtraCost;
use messaging_link_quinn::{
    DEFAULT_PORT, DEFAULT_SEND_WINDOW, Discovery, GROUP, InterfacePatternError, InterfaceRule,
    QuinnConfig, Unheard, decode_addr, encode_addr,
};

#[test]
fn the_announcement_group_is_ff02_114() {
    assert_eq!(GROUP.to_string(), "ff02::114");
}

#[test]
fn the_default_announcement_port_is_7700() {
    assert_eq!(DEFAULT_PORT, 7_700);
}

#[test]
fn a_new_rule_uses_the_interfaces_it_names_at_no_extra_cost() -> Result<(), InterfacePatternError> {
    let rule = InterfaceRule::new("wwan*".parse()?);
    assert!(rule.used && rule.pattern.matches("wwan0"));
    assert_eq!(rule.extra_cost, ExtraCost::default());
    Ok(())
}

#[test]
fn a_node_is_discovered_by_multicast_to_the_default_port_unless_told_otherwise() {
    assert_eq!(
        Discovery::default(),
        Discovery::LinkLocal { port: DEFAULT_PORT }
    );
}

#[test]
fn a_node_that_multicast_cannot_help_is_told_what_to_do() -> Result<(), AddrParseError> {
    let (both, ipv4) = ("[::]:7300".parse()?, "0.0.0.0:7300".parse()?);
    let unheard = Unheard::on(ipv4, &Discovery::LINK_LOCAL).map(|unheard| unheard.to_string());
    let unheard = unheard.unwrap_or_default();
    for needle in ["on 0.0.0.0:7300, IPv4 alone", "listen on [::]:7300,"] {
        assert!(unheard.contains(needle), "{needle}: {unheard}");
    }
    assert_eq!(Unheard::on(both, &Discovery::LINK_LOCAL), None);
    assert_eq!(Unheard::on(ipv4, &Discovery::None), None);
    Ok(())
}

/// Multicast is heard, and what it tells of dialed, by the link-local address of an interface.
#[test]
fn a_node_on_one_ipv6_address_is_helped_by_multicast_only_if_that_is_link_local()
-> Result<(), AddrParseError> {
    let said = |listen: &str| -> Result<_, AddrParseError> {
        let unheard = Unheard::on(listen.parse()?, &Discovery::LINK_LOCAL);
        Ok(unheard.map(|unheard| unheard.to_string()))
    };
    for listen in ["[::1]:7300", "[2001:db8::1]:7300"] {
        let unheard = said(listen)?.unwrap_or_default();
        for needle in [
            "needs an IPv6 link-local address",
            &format!("on {listen} alone"),
            "listen on [::]:7300,",
        ] {
            assert!(unheard.contains(needle), "{needle}: {unheard}");
        }
    }
    assert_eq!(said("[fe80::1%5]:7300")?, None);
    Ok(())
}

#[test]
fn an_ipv4_address_encodes_as_family_octets_and_big_endian_port_and_decodes_back()
-> Result<(), AddrParseError> {
    let addr: SocketAddr = "192.0.2.7:7101".parse()?;
    assert_eq!(encode_addr(addr), vec![4, 192, 0, 2, 7, 0x1b, 0xbd]);
    assert_eq!(decode_addr(&encode_addr(addr)), Some(addr));
    Ok(())
}

#[test]
fn an_ipv6_address_round_trips_and_an_unknown_family_decodes_to_none() -> Result<(), AddrParseError>
{
    let addr: SocketAddr = "[fe80::1]:7101".parse()?;
    assert_eq!(decode_addr(&encode_addr(addr)), Some(addr));
    assert_eq!(decode_addr(&[9, 0, 0]), None);
    Ok(())
}

#[test]
fn a_default_quinn_config_has_the_default_send_window_and_takes_another() {
    let mut config = QuinnConfig::default();
    assert_eq!(config.send_window, DEFAULT_SEND_WINDOW);
    config.send_window = NonZeroU64::new(64 * 1024).unwrap();
    assert_eq!(config.send_window.get(), 64 * 1024);
}

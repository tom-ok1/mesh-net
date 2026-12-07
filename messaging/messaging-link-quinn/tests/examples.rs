use std::net::{AddrParseError, SocketAddr};
use std::num::NonZeroU64;

use messaging_link_quinn::{
    BeaconConfig, DEFAULT_PORT, DEFAULT_SEND_WINDOW, GROUP, InterfaceSelection, QuinnConfig,
    decode_addr, encode_addr,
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
fn a_selection_of_named_interfaces_is_not_all_interfaces() {
    let named = InterfaceSelection::Named(vec!["en0".to_owned(), "lo0".to_owned()]);
    assert_ne!(named, InterfaceSelection::All);
}

#[test]
fn a_new_beacon_config_discovers_on_every_interface_at_the_default_port_announcing_the_quic_port() {
    let config = BeaconConfig::new(7_101);
    assert_eq!(config.interfaces, InterfaceSelection::All);
    assert_eq!(config.port, DEFAULT_PORT);
    assert_eq!(config.quic_port, 7_101);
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

//! The preference a QUIC link carries: what the table of the end that holds the link
//! gives the interface the link runs over, else the default, 0. Each end reads its own
//! table. The scoped links run over an interface with `fe80::1`, named by
//! `MESH_LINK_LOCAL_INTERFACE`: `cargo xtask link-local` runs them in a network namespace
//! with such an interface, and on macOS `lo0` is one.

use std::net::{Ipv6Addr, SocketAddr};

use messaging_link::{Preference, Transport};
use messaging_link_quinn::{QuinnConfig, QuinnTransport};

type TestResult<T = ()> = Result<T, Box<dyn std::error::Error>>;

const PATIENCE: std::time::Duration = std::time::Duration::from_secs(3);

fn transport(seed: u8, table: &[(&str, i32)]) -> TestResult<QuinnTransport> {
    let mut config = QuinnConfig::default();
    config.interface_preference = table
        .iter()
        .map(|&(name, preference)| (name.to_owned(), Preference::from_raw(preference)))
        .collect();
    let trusted = messaging_testkit::members(&[1, 2])?;
    Ok(QuinnTransport::bind_with(
        "[::]:0".parse()?,
        [seed; 32],
        &trusted,
        config,
    )?)
}

/// The name and index of the interface with `fe80::1`.
fn interface() -> TestResult<(String, u32)> {
    let name = std::env::var("MESH_LINK_LOCAL_INTERFACE")
        .map_err(|_| "MESH_LINK_LOCAL_INTERFACE names no interface: run cargo xtask link-local")?;
    let index = nix::net::if_::if_nametoindex(name.as_str())?;
    Ok((name, index))
}

/// The preference of the link `from` dials to `to`, at the dialer and at `listener`.
async fn preferences(
    from: &QuinnTransport,
    listener: &QuinnTransport,
    to: SocketAddr,
) -> TestResult<(Preference, Preference)> {
    let (dialed, accepted) = tokio::join!(
        tokio::time::timeout(PATIENCE, from.connect(&to)),
        tokio::time::timeout(PATIENCE, listener.accept())
    );
    Ok((dialed??.preference, accepted??.preference))
}

#[tokio::test]
#[ignore = "needs an interface with fe80::1: cargo xtask link-local"]
async fn a_link_over_a_listed_interface_carries_its_preference_and_one_over_an_unlisted_interface_the_default()
-> TestResult {
    let (interface, index) = interface()?;
    for (dialer_table, listener_table, expected) in [
        (
            vec![("en0", 3)],
            vec![(interface.as_str(), 7), ("en0", 3)],
            (Preference::default(), Preference::from_raw(7)),
        ),
        (
            vec![(interface.as_str(), -4)],
            vec![],
            (Preference::from_raw(-4), Preference::default()),
        ),
    ] {
        let dialer = transport(1, &dialer_table)?;
        let listener = transport(2, &listener_table)?;
        let port = listener.local_addr()?.port();
        let on_interface = SocketAddr::V6(std::net::SocketAddrV6::new(
            Ipv6Addr::new(0xfe80, 0, 0, 0, 0, 0, 0, 1),
            port,
            0,
            index,
        ));
        assert_eq!(
            preferences(&dialer, &listener, on_interface).await?,
            expected,
            "(dialer, listener) with tables {dialer_table:?} and {listener_table:?}"
        );
    }
    Ok(())
}

#[tokio::test]
async fn a_link_to_an_address_without_a_scope_has_the_default_preference_whatever_the_table_lists()
-> TestResult {
    let every_loopback = [("lo0", 7), ("lo", 7)];
    let dialer = transport(1, &every_loopback)?;
    let listener = transport(2, &every_loopback)?;
    let port = listener.local_addr()?.port();
    for to in [
        SocketAddr::from(([127, 0, 0, 1], port)),
        SocketAddr::from((Ipv6Addr::LOCALHOST, port)),
    ] {
        assert_eq!(
            preferences(&dialer, &listener, to).await?,
            (Preference::default(), Preference::default()),
            "(dialer, listener) to {to}"
        );
    }
    Ok(())
}

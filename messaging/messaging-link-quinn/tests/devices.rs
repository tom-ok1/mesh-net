//! What the system does with a socket bound to an interface. The first tests run over
//! the loopback interface of any host. The ignored one needs a network namespace it may
//! change, as `cargo xtask link-local` gives each test binary, and the command `ip`:
//! Linux only.

use std::net::{IpAddr, Ipv4Addr, SocketAddr};
use std::num::NonZeroU32;
use std::process::Command;
use std::time::Duration;

use messaging_link::{
    AttachmentId, Beacon, BeaconEvent, Lane, LaneSender, LinkReceiver, LinkSender, NetworkName,
    Transport,
};
use messaging_link_quinn::{
    Attachments, Coverage, Discovery, Host, Network, QuicAddr, QuinnConfig, QuinnTransport,
    ThisHost, attach, decode_addr,
};
use nix::net::if_::{InterfaceFlags, if_nametoindex};
use socket2::SockRef;
use tokio::time::timeout;

type TestResult<T = ()> = Result<T, Box<dyn std::error::Error>>;

const PATIENCE: Duration = Duration::from_secs(5);

fn node(seed: u8, networks: &[(&str, &str)]) -> TestResult<(QuinnTransport, Attachments)> {
    let networks = networks
        .iter()
        .map(|&(name, interface)| {
            let mut network = Network::new(NetworkName::new(name)?);
            network.interfaces = vec![interface.parse()?];
            Ok(network)
        })
        .collect::<TestResult<_>>()?;
    let (transport, listening) = QuinnTransport::listening(
        "[::]:0".parse()?,
        [seed; 32],
        &messaging_testkit::members(&[1, 2])?,
        &QuinnConfig::default(),
        Coverage::Networks(networks),
        ThisHost,
    )?;
    Ok((transport, listening.discovered(|_| Discovery::None)?))
}

fn loopback() -> TestResult<String> {
    nix::ifaddrs::getifaddrs()?
        .find(|entry| entry.flags.contains(InterfaceFlags::IFF_LOOPBACK))
        .map(|entry| entry.interface_name)
        .ok_or_else(|| "no loopback interface".into())
}

#[test]
fn a_socket_of_an_interface_is_bound_to_it_for_either_family() -> TestResult {
    let mut network = Network::new(NetworkName::new("host")?);
    network.interfaces = vec![loopback()?.parse()?];
    let matched = attach(&[network], &ThisHost.interfaces()?);
    let on = matched.attachments.values().next().ok_or("not attached")?;
    let index = NonZeroU32::new(on.interface.index);
    assert!(index.is_some());
    let v4 = ThisHost.bind(on, "127.0.0.1:0".parse()?)?;
    assert_eq!(SockRef::from(&v4).device_index_v4()?, index);
    let v6 = ThisHost.bind(on, "[::1]:0".parse()?)?;
    assert_eq!(SockRef::from(&v6).device_index_v6()?, index);
    Ok(())
}

#[tokio::test]
async fn nodes_exchange_messages_over_sockets_bound_to_the_loopback_interface() -> TestResult {
    let loopback = loopback()?;
    let index = AttachmentId::from_raw(if_nametoindex(loopback.as_str())?);
    let (a, _a) = node(1, &[("host", &loopback)])?;
    let (b, attachments) = node(2, &[("host", &loopback)])?;
    let BeaconEvent::AttachmentUp {
        attachment,
        routable,
        ..
    } = timeout(PATIENCE, attachments.recv()).await??
    else {
        return Err("the loopback interface did not come up".into());
    };
    assert_eq!(attachment, index);
    let there = routable
        .iter()
        .filter_map(|addr| decode_addr(addr))
        .find(|addr| addr.ip() == Ipv4Addr::LOCALHOST)
        .ok_or("no address on loopback")?;
    let network = NetworkName::new("host")?;
    let to = QuicAddr::on(network, there);
    let (dialed, accepted) = tokio::join!(
        timeout(PATIENCE, a.connect(&to)),
        timeout(PATIENCE, b.accept())
    );
    let (dialed, mut accepted) = (dialed??, accepted??);
    assert_eq!((dialed.attachment, dialed.network), (Some(index), network));
    assert_eq!(
        (accepted.attachment, accepted.network),
        (Some(index), network)
    );
    let mut lane = dialed.sender.lane(Lane::new(0).ok_or("no lane 0")?);
    lane.send(b"over loopback".to_vec()).await?;
    assert_eq!(accepted.receiver.recv().await?, b"over loopback");
    Ok(())
}

fn ip(arguments: &str) -> TestResult {
    let ran = Command::new("ip").args(arguments.split(' ')).output()?;
    if ran.status.success() {
        return Ok(());
    }
    let said = String::from_utf8_lossy(&ran.stderr);
    Err(format!("ip {arguments}: {said}").into())
}

/// The bytes that arrived at `interface` since it was made.
fn received(interface: &str) -> TestResult<u64> {
    let counts = std::fs::read_to_string("/proc/net/dev")?;
    let row = counts
        .lines()
        .find_map(|line| line.trim().strip_prefix(&format!("{interface}:")))
        .ok_or_else(|| format!("no {interface}"))?;
    Ok(row.split_whitespace().next().ok_or("no count")?.parse()?)
}

/// What the far ends of the networks a and b received while `from` dialed `to` in vain.
async fn received_while_dialing(from: &QuinnTransport, to: &QuicAddr) -> TestResult<[u64; 2]> {
    let before = [received("a1")?, received("b1")?];
    let dialed = timeout(Duration::from_millis(1_500), from.connect(to)).await;
    assert!(dialed.is_err(), "a dial to no one ended: {dialed:?}");
    Ok([received("a1")? - before[0], received("b1")? - before[1]])
}

/// The address is on neither subnet, and both networks have a route to everywhere, the
/// one of a preferred. A dial without a list of networks follows it, so the setup is what
/// it claims. The first datagram of a dial is padded to 1 200 bytes, more than all the
/// system itself sends in the time.
#[tokio::test]
#[ignore = "needs a Linux network namespace it may change: cargo xtask link-local"]
async fn a_dial_on_a_network_leaves_by_it_while_the_default_route_points_to_another() -> TestResult
{
    const FIRST_DATAGRAM: u64 = 1_200;
    for (network, subnet, metric) in [("a", 1, 10), ("b", 2, 20)] {
        ip(&format!(
            "link add {network}0 type veth peer name {network}1"
        ))?;
        ip(&format!("addr add 10.{subnet}.0.1/24 dev {network}0"))?;
        ip(&format!("link set {network}0 up"))?;
        ip(&format!("link set {network}1 up"))?;
        ip(&format!(
            "neigh replace 10.{subnet}.0.2 lladdr 02:00:00:00:00:0{subnet} dev {network}0"
        ))?;
        ip(&format!(
            "route add default via 10.{subnet}.0.2 dev {network}0 metric {metric}"
        ))?;
    }
    let nowhere: SocketAddr = "198.51.100.7:7300".parse()?;

    let unlisted = QuinnTransport::bind(
        "[::]:0".parse()?,
        [1; 32],
        &messaging_testkit::members(&[1, 2])?,
    )?;
    let [by_a, by_b] = received_while_dialing(&unlisted, &nowhere.into()).await?;
    assert!(
        by_a >= FIRST_DATAGRAM && by_b < FIRST_DATAGRAM,
        "the default route does not point to a: {by_a} B by a, {by_b} B by b"
    );

    let (listed, _attachments) = node(1, &[("a", "a0"), ("b", "b0")])?;
    for (name, leaves_by) in [("a", 0), ("b", 1)] {
        let to = QuicAddr::on(NetworkName::new(name)?, nowhere);
        let by = received_while_dialing(&listed, &to).await?;
        assert!(
            by[leaves_by] >= FIRST_DATAGRAM && by[1 - leaves_by] < FIRST_DATAGRAM,
            "a dial on {name}: {} B by a, {} B by b",
            by[0],
            by[1]
        );
    }
    Ok(())
}

/// The system lists the second address under the label, which has the number of `d0`.
#[tokio::test]
#[ignore = "needs a Linux network namespace it may change: cargo xtask link-local"]
async fn an_address_under_a_label_is_one_more_of_its_interface() -> TestResult {
    ip("link add d0 type veth peer name d1")?;
    ip("link set d0 addrgenmode none")?;
    ip("-6 addr add fe80::7/64 dev d0 nodad")?;
    ip("addr add 10.8.0.1/24 dev d0")?;
    ip("addr add 10.9.0.1/24 dev d0 label d0:1")?;
    ip("link set d0 up")?;
    ip("link set d1 up")?;
    let listed = nix::ifaddrs::getifaddrs()?.any(|entry| entry.interface_name == "d0:1");
    assert!(listed, "the system lists no label, so this shows nothing");

    let mut network = Network::new(NetworkName::new("wire")?);
    network.interfaces = vec!["d0".parse()?];
    let matched = attach(&[network], &ThisHost.interfaces()?);
    let [on] = matched.attachments.values().collect::<Vec<_>>()[..] else {
        return Err(format!("{matched:?}").into());
    };
    assert_eq!(on.interface.name, "d0");
    assert_eq!(on.link_local, Some("fe80::7".parse()?));
    assert_eq!(
        on.routable,
        ["10.8.0.1".parse::<IpAddr>()?, "10.9.0.1".parse()?]
    );
    Ok(())
}

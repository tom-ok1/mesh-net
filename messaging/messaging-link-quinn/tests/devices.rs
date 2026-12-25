//! What the system does with a socket bound to an interface. The first tests run over
//! the loopback interface of any host. The ignored one needs a network namespace it may
//! change, as `cargo xtask link-local` gives each test binary, and the command `ip`:
//! Linux only.

use std::net::{IpAddr, Ipv4Addr, SocketAddr};
use std::num::NonZeroU32;
use std::process::Command;
use std::time::Duration;

use messaging_link::{
    AttachmentId, Beacon, BeaconEvent, Lane, LaneSender, LinkReceiver, LinkSender, Transport,
};
use messaging_link_quinn::{
    Attachment, Attachments, Discovery, Host, InterfaceRule, QuinnConfig, QuinnTransport, ThisHost,
    attach, decode_addr,
};
use nix::net::if_::{InterfaceFlags, if_nametoindex};
use socket2::SockRef;
use tokio::time::timeout;

type TestResult<T = ()> = Result<T, Box<dyn std::error::Error>>;

const PATIENCE: Duration = Duration::from_secs(5);

/// The interfaces `names` alone, each named in full.
fn alone(names: &[&str]) -> TestResult<Vec<InterfaceRule>> {
    let mut others = InterfaceRule::new("*".parse()?);
    others.used = false;
    let mut rules = names
        .iter()
        .map(|name| Ok(InterfaceRule::new(name.parse()?)))
        .collect::<TestResult<Vec<_>>>()?;
    rules.push(others);
    Ok(rules)
}

fn node(seed: u8, names: &[&str]) -> TestResult<(QuinnTransport, Attachments)> {
    let (transport, listening) = QuinnTransport::listening(
        "[::]:0".parse()?,
        [seed; 32],
        &messaging_testkit::members(&[1, 2])?,
        &QuinnConfig::default(),
        alone(names)?,
        ThisHost,
    )?;
    Ok((transport, listening.discovered(Discovery::None)?))
}

/// The attachment of a node on the interface `name` of this host alone.
fn attachment(name: &str) -> TestResult<Attachment> {
    let attached = attach(&alone(&[name])?, &ThisHost.interfaces()?, "[::]:0".parse()?);
    let [on] = attached.values().collect::<Vec<_>>()[..] else {
        return Err(format!("{attached:?}").into());
    };
    Ok(on.clone())
}

fn index(name: &str) -> TestResult<AttachmentId> {
    Ok(AttachmentId::from_raw(if_nametoindex(name)?))
}

fn loopback() -> TestResult<String> {
    nix::ifaddrs::getifaddrs()?
        .find(|entry| entry.flags.contains(InterfaceFlags::IFF_LOOPBACK))
        .map(|entry| entry.interface_name)
        .ok_or_else(|| "no loopback interface".into())
}

#[test]
fn a_socket_of_an_interface_is_bound_to_it_for_either_family() -> TestResult {
    let on = &attachment(&loopback()?)?;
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
    let index = index(&loopback)?;
    let (a, _a) = node(1, &[&loopback])?;
    let (b, attachments) = node(2, &[&loopback])?;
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
    let to = a.over(index, &there.into());
    let (dialed, accepted) = tokio::join!(
        timeout(PATIENCE, a.connect(&to)),
        timeout(PATIENCE, b.accept())
    );
    let (dialed, mut accepted) = (dialed??, accepted??);
    assert_eq!((dialed.attachment, accepted.attachment), (index, index));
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

/// What the far ends of a and b received since `before`.
fn received_since(before: [u64; 2]) -> TestResult<[u64; 2]> {
    Ok([received("a1")? - before[0], received("b1")? - before[1]])
}

/// The address is on neither subnet, and both interfaces have a route to everywhere, the
/// one of a preferred. A socket of no interface follows it, so the setup is what it claims.
/// The first datagram of a dial is padded to 1 200 bytes, more than all the system itself
/// sends in the time.
#[tokio::test]
#[ignore = "needs a Linux network namespace it may change: cargo xtask link-local"]
async fn a_dial_leaves_by_its_attachment_while_the_default_route_points_to_another() -> TestResult {
    const FIRST_DATAGRAM: u64 = 1_200;
    for (end, subnet, metric) in [("a", 1, 10), ("b", 2, 20)] {
        ip(&format!("link add {end}0 type veth peer name {end}1"))?;
        ip(&format!("addr add 10.{subnet}.0.1/24 dev {end}0"))?;
        ip(&format!("link set {end}0 up"))?;
        ip(&format!("link set {end}1 up"))?;
        ip(&format!(
            "neigh replace 10.{subnet}.0.2 lladdr 02:00:00:00:00:0{subnet} dev {end}0"
        ))?;
        ip(&format!(
            "route add default via 10.{subnet}.0.2 dev {end}0 metric {metric}"
        ))?;
    }
    let nowhere: SocketAddr = "198.51.100.7:7300".parse()?;

    let before = received_since([0, 0])?;
    let anywhere = std::net::UdpSocket::bind("[::]:0")?;
    let datagram = [0; 1_200];
    anywhere.send_to(&datagram, "[::ffff:198.51.100.7]:7300")?;
    let [by_a, by_b] = received_since(before)?;
    assert!(
        by_a >= FIRST_DATAGRAM && by_b < FIRST_DATAGRAM,
        "the default route does not point to a: {by_a} B by a, {by_b} B by b"
    );

    let (node, _attachments) = node(1, &["a0", "b0"])?;
    for (name, leaves_by) in [("a0", 0), ("b0", 1)] {
        let to = node.over(index(name)?, &nowhere.into());
        let before = received_since([0, 0])?;
        let dialed = timeout(Duration::from_millis(1_500), node.connect(&to)).await;
        assert!(dialed.is_err(), "a dial to no one ended: {dialed:?}");
        let by = received_since(before)?;
        // A dial given up says so in a datagram as long as its first, by its own interface.
        // It has left before the next dial is counted.
        drop(timeout(Duration::from_millis(300), std::future::pending::<()>()).await);
        assert!(
            by[leaves_by] >= FIRST_DATAGRAM && by[1 - leaves_by] < FIRST_DATAGRAM,
            "a dial from {name}: {} B by a, {} B by b",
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

    let on = attachment("d0")?;
    assert_eq!(on.interface.name, "d0");
    assert_eq!(on.link_local, Some("fe80::7".parse()?));
    assert_eq!(
        on.routable,
        ["10.8.0.1".parse::<IpAddr>()?, "10.9.0.1".parse()?]
    );
    Ok(())
}

/// A cable and Wi-Fi of each of two nodes into one LAN, which is a bridge here. Every
/// interface has a link-local address alone, so what a dial leaves by is what its socket is
/// bound to.
#[tokio::test]
#[ignore = "needs a Linux network namespace it may change: cargo xtask link-local"]
async fn two_interfaces_on_one_segment_have_a_link_each_to_one_peer_side_by_side() -> TestResult {
    ip("link add lan type bridge")?;
    ip("link set lan up")?;
    for (host, name) in [(1, "wired-a"), (2, "wifi-a"), (3, "wired-b"), (4, "wifi-b")] {
        ip(&format!("link add {name} type veth peer name port{host}"))?;
        ip(&format!("link set {name} addrgenmode none"))?;
        ip(&format!("-6 addr add fe80::{host}/64 dev {name} nodad"))?;
        ip(&format!("link set port{host} master lan"))?;
        ip(&format!("link set port{host} up"))?;
        ip(&format!("link set {name} up"))?;
    }
    let (a, _a) = node(1, &["wired-a", "wifi-a"])?;
    let (b, _b) = node(2, &["wired-b", "wifi-b"])?;
    let port = b.local_addr().port();
    let mut links = Vec::new();
    for (host, from, at) in [(3, "wired-a", "wired-b"), (4, "wifi-a", "wifi-b")] {
        let there: SocketAddr = format!("[fe80::{host}]:{port}").parse()?;
        let to = a.over(index(from)?, &there.into());
        let (dialed, accepted) = tokio::join!(
            timeout(PATIENCE, a.connect(&to)),
            timeout(PATIENCE, b.accept())
        );
        let (dialed, accepted) = (dialed??, accepted??);
        assert_eq!(
            (dialed.attachment, accepted.attachment),
            (index(from)?, index(at)?)
        );
        links.push((dialed, accepted));
    }
    for (dialed, accepted) in &mut links {
        let mut lane = dialed.sender.lane(Lane::new(0).ok_or("no lane 0")?);
        lane.send(b"over the lan".to_vec()).await?;
        let heard = timeout(PATIENCE, accepted.receiver.recv()).await??;
        assert_eq!(heard, b"over the lan");
    }
    Ok(())
}

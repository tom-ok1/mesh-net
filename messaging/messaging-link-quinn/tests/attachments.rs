//! A node on several interfaces: a socket for each, which says which attachment a link is
//! on, and a beacon for each. The host is made up: its interfaces hold addresses of
//! loopback or of nobody, and come, go and change when the test says so, and a socket
//! bound to one is a plain socket on its address, or on 127.0.0.1. What the system does
//! with a socket bound to a device is in devices.rs.

use std::collections::{BTreeMap, BTreeSet};
use std::io;
use std::net::{IpAddr, Ipv4Addr, Ipv6Addr, SocketAddr, UdpSocket};
use std::sync::atomic::{AtomicBool, AtomicUsize, Ordering};
use std::sync::{Arc, Mutex, PoisonError};
use std::time::Duration;

use futures_util::StreamExt;
use futures_util::stream::FuturesUnordered;
use messaging_link::{
    AttachmentId, Beacon, BeaconEvent, ExtraCost, Lane, LaneSender, LinkError, LinkErrorKind,
    LinkReceiver, LinkSender, NodeId, Transport,
};
use messaging_link_quinn::{
    Attached, Attachment, Attachments, Discovery, Host, Interface, InterfaceAddress, InterfaceRule,
    QuicAddr, QuinnConfig, QuinnTransport, addresses, decode_addr, encode_addr,
};
use messaging_link_tls::{TlsConfigs, tls_configs};
use tokio::sync::Notify;
use tokio::time::timeout;

type TestResult<T = ()> = Result<T, Box<dyn std::error::Error>>;

const PATIENCE: Duration = Duration::from_secs(5);
const QUIET: Duration = Duration::from_millis(300);
/// An interface that is back is up again within this, whatever was under way on it.
const SOON: Duration = Duration::from_secs(2);
const WLAN: AttachmentId = AttachmentId::from_raw(3);
const WWAN: AttachmentId = AttachmentId::from_raw(5);

/// By the name of an interface, its number and its addresses.
type Held = BTreeMap<String, (u32, Vec<InterfaceAddress>)>;

/// The interfaces of a host. One that holds an address of loopback is flagged loopback,
/// since only there other nodes dial such an address. A socket on a name in `refused` is
/// refused, and one on an address this machine does not hold is on 127.0.0.1, at a port of
/// its own.
#[derive(Clone, Default)]
struct FakeHost {
    interfaces: Arc<Mutex<Held>>,
    refused: Arc<Mutex<(Vec<String>, Option<io::ErrorKind>)>>,
    /// The system does not say which interfaces there are.
    unlisted: Arc<AtomicBool>,
}

impl FakeHost {
    /// A host with `wlan0` at 127.0.0.1 and `wwan0` at `::1`.
    fn on_both() -> TestResult<Self> {
        let host = Self::default();
        host.hold("wlan0", WLAN, "127.0.0.1", 32)?;
        host.hold("wwan0", WWAN, "::1", 128)?;
        Ok(host)
    }

    fn hold(&self, name: &str, id: AttachmentId, ip: &str, prefix: u8) -> TestResult {
        self.hold_all(name, id, &[(ip, prefix)])
    }

    fn hold_all(&self, name: &str, id: AttachmentId, held: &[(&str, u8)]) -> TestResult {
        let held = held
            .iter()
            .map(|(ip, prefix)| {
                Ok(InterfaceAddress {
                    ip: ip.parse()?,
                    prefix: *prefix,
                })
            })
            .collect::<TestResult<_>>()?;
        self.interfaces
            .lock()
            .unwrap_or_else(PoisonError::into_inner)
            .insert(name.to_owned(), (id.as_raw(), held));
        Ok(())
    }

    fn lose(&self, name: &str) {
        self.interfaces
            .lock()
            .unwrap_or_else(PoisonError::into_inner)
            .remove(name);
    }

    fn refuse(&self, names: &[&str], kind: io::ErrorKind) {
        let names = names.iter().map(|&name| name.to_owned()).collect();
        *self.refused.lock().unwrap_or_else(PoisonError::into_inner) = (names, Some(kind));
    }

    fn allow(&self) {
        *self.refused.lock().unwrap_or_else(PoisonError::into_inner) = Default::default();
    }
}

impl Host for FakeHost {
    fn interfaces(&self) -> io::Result<Vec<Interface>> {
        if self.unlisted.load(Ordering::Relaxed) {
            return Err(io::ErrorKind::OutOfMemory.into());
        }
        let interfaces = self
            .interfaces
            .lock()
            .unwrap_or_else(PoisonError::into_inner);
        Ok(interfaces
            .iter()
            .map(|(name, (index, addresses))| Interface {
                index: *index,
                name: name.clone(),
                loopback: addresses.iter().any(|held| held.ip.is_loopback()),
                multicast: true,
                addresses: addresses.clone(),
            })
            .collect())
    }

    fn binds(&self, on: &Attachment, listen: SocketAddr) -> Vec<SocketAddr> {
        addresses(on, listen)
    }

    fn bind(&self, on: &Attachment, addr: SocketAddr) -> io::Result<UdpSocket> {
        let refused = self.refused.lock().unwrap_or_else(PoisonError::into_inner);
        match &*refused {
            (names, Some(kind)) if names.contains(&on.interface.name) => Err((*kind).into()),
            _ if [
                IpAddr::from(Ipv4Addr::LOCALHOST),
                Ipv6Addr::LOCALHOST.into(),
            ]
            .contains(&addr.ip()) =>
            {
                UdpSocket::bind(addr)
            }
            _ => UdpSocket::bind("127.0.0.1:0"),
        }
    }
}

fn named(interfaces: &[&str]) -> TestResult<Vec<InterfaceRule>> {
    let rule = |name: &&str| Ok(InterfaceRule::new(name.parse()?));
    interfaces.iter().map(rule).collect()
}

fn listening(
    listen: &str,
    seed: u8,
    host: &FakeHost,
    rules: Vec<InterfaceRule>,
    discovery: Discovery,
) -> TestResult<(QuinnTransport, Attachments)> {
    let members = messaging_testkit::members(&[1, 2])?;
    let config = QuinnConfig::default();
    let (transport, listening) = QuinnTransport::listening(
        listen.parse()?,
        [seed; 32],
        &members,
        &config,
        rules,
        host.clone(),
    )?;
    let attachments = listening.discovered(discovery)?;
    Ok((transport, attachments))
}

/// A node on every interface of `host`, with rules that name `wlan0` and `wwan0` in full,
/// since those hold addresses of loopback.
fn attached(
    seed: u8,
    host: &FakeHost,
    discovery: Discovery,
) -> TestResult<(QuinnTransport, Attachments)> {
    listening("[::]:0", seed, host, named(&["wlan0", "wwan0"])?, discovery)
}

struct Node {
    transport: QuinnTransport,
    attachments: Attachments,
    /// Where each interface reaches the node.
    at: BTreeMap<AttachmentId, SocketAddr>,
}

impl Node {
    fn at(&self, id: AttachmentId) -> TestResult<SocketAddr> {
        Ok(*self.at.get(&id).ok_or("the node is not on it")?)
    }
}

async fn next(attachments: &Attachments) -> TestResult<BeaconEvent> {
    Ok(timeout(PATIENCE, attachments.recv()).await??)
}

/// Asserts that `attachments` has nothing more to say.
async fn quiet(attachments: &Attachments) -> TestResult {
    match timeout(QUIET, attachments.recv()).await {
        Err(_) => Ok(()),
        Ok(said) => Err(format!("{said:?}").into()),
    }
}

async fn up(attachments: &Attachments) -> TestResult<(AttachmentId, SocketAddr)> {
    came_up(&next(attachments).await?)
}

fn came_up(event: &BeaconEvent) -> TestResult<(AttachmentId, SocketAddr)> {
    let BeaconEvent::AttachmentUp {
        attachment,
        routable,
        ..
    } = event
    else {
        return Err(format!("expected AttachmentUp, got {event:?}").into());
    };
    let [addr] = routable.as_slice() else {
        return Err(format!("{routable:?}").into());
    };
    Ok((*attachment, decode_addr(addr).ok_or("no address")?))
}

/// A node with seed `seed` on every interface of `host`, which are as many as `expected`,
/// and which nothing discovers.
async fn on(seed: u8, host: &FakeHost, expected: &[AttachmentId]) -> TestResult<Node> {
    let (transport, attachments) = attached(seed, host, Discovery::None)?;
    let mut at = BTreeMap::new();
    for expected in expected {
        let (attachment, addr) = up(&attachments).await?;
        assert_eq!(attachment, *expected);
        at.insert(attachment, addr);
    }
    Ok(Node {
        transport,
        attachments,
        at,
    })
}

async fn on_both(seed: u8, host: &FakeHost) -> TestResult<Node> {
    on(seed, host, &[WLAN, WWAN]).await
}

fn over(attachment: AttachmentId, addr: SocketAddr) -> QuicAddr {
    QuicAddr {
        over: Some(attachment),
        addr,
    }
}

type QuinnLink =
    messaging_link::Link<messaging_link_quinn::QuinnSender, messaging_link_quinn::QuinnReceiver>;

/// The two ends of a link from `from` to `to`, a dial it makes to `there`.
async fn linked(
    from: &QuinnTransport,
    there: &QuicAddr,
    to: &QuinnTransport,
) -> TestResult<(QuinnLink, QuinnLink)> {
    let (dialed, accepted) = tokio::join!(
        timeout(PATIENCE, from.connect(there)),
        timeout(PATIENCE, to.accept())
    );
    Ok((dialed??, accepted??))
}

/// Lets go of the sockets of the interfaces that went, as a node does that waits for dials:
/// one that comes back is on the same port.
async fn let_go(transport: &QuinnTransport) -> TestResult {
    match timeout(QUIET, transport.accept()).await {
        Err(_) => Ok(()),
        Ok(link) => Err(format!("{link:?}").into()),
    }
}

/// The next attachment of a node that comes up, once the socket it had on the port is let go
/// of. Until then the new one is refused.
async fn up_again(
    transport: &QuinnTransport,
    attachments: &Attachments,
) -> TestResult<(AttachmentId, SocketAddr)> {
    let coming = async {
        loop {
            let_go(transport).await?;
            drop(attachments.rescan().await);
            if let Ok(event) = timeout(QUIET, attachments.recv()).await {
                return came_up(&event?);
            }
        }
    };
    timeout(SOON, coming)
        .await
        .map_err(|_| "it is not up again soon")?
}

/// Asserts that what `from` sends arrives at `to`.
async fn passes(from: &QuinnLink, to: &mut QuinnLink) -> TestResult {
    let mut lane = from.sender.lane(Lane::new(0).ok_or("no lane 0")?);
    lane.send(b"over it".to_vec()).await?;
    assert_eq!(timeout(PATIENCE, to.receiver.recv()).await??, b"over it");
    Ok(())
}

#[tokio::test]
async fn a_link_has_the_attachment_of_the_socket_it_came_up_on_at_both_ends() -> TestResult {
    let host = FakeHost::on_both()?;
    let (a, b) = (on_both(1, &host).await?, on_both(2, &host).await?);
    for id in [WLAN, WWAN] {
        let there = b.at(id)?;
        let seed = QuicAddr::from(there);
        for to in [over(id, there), a.transport.over(id, &seed)] {
            let (dialed, accepted) = linked(&a.transport, &to, &b.transport).await?;
            assert_eq!(dialed.attachment, id, "dialed {to:?}");
            assert_eq!(accepted.attachment, id, "accepted, dialed {to:?}");
        }
    }
    Ok(())
}

/// The address would be reached from the other interface, so what refuses the dial is
/// that the one named is not there, or that none is named.
#[tokio::test]
async fn an_address_is_dialed_from_exactly_the_attachment_named_or_not_at_all() -> TestResult {
    let host = FakeHost::on_both()?;
    let b = on_both(2, &host).await?;
    let only_wwan = FakeHost::default();
    only_wwan.hold("wwan0", WWAN, "::1", 128)?;
    let (a, _attachments) = attached(1, &only_wwan, Discovery::None)?;
    let there = b.at(WWAN)?;
    for (to, reached) in [
        (there.into(), false),
        (over(WLAN, there), false),
        (over(WWAN, there), true),
    ] {
        let (dialed, _) = tokio::join!(
            timeout(PATIENCE, a.connect(&to)),
            timeout(QUIET, b.transport.accept())
        );
        assert_eq!(dialed?.is_ok(), reached, "{to:?}");
    }
    Ok(())
}

/// Every address leads to 127.0.0.1, where a packet would arrive: the sockets of this host
/// are all there or on `::1`.
#[tokio::test]
async fn a_dial_its_interface_cannot_make_fails_at_once_and_sends_nothing() -> TestResult {
    const ETH0: AttachmentId = AttachmentId::from_raw(7);
    let there = tokio::net::UdpSocket::bind("127.0.0.1:0").await?;
    let port = there.local_addr()?.port();
    for (what, lo_is_used, id, to, said) in [
        (
            "on the link of loopback",
            true,
            ETH0,
            format!("127.0.0.1:{port}"),
            "on the link of another interface than eth0",
        ),
        (
            "on the link of an interface that is not used",
            false,
            ETH0,
            format!("127.0.0.1:{port}"),
            "on the link of another interface than eth0",
        ),
        (
            "of a family the interface has no address of",
            true,
            WWAN,
            format!("203.0.113.7:{port}"),
            "wwan0 has no address to dial it from",
        ),
        (
            "link-local, where the interface has no such address",
            true,
            ETH0,
            format!("[fe80::7]:{port}"),
            "eth0 has no address to dial it from",
        ),
        (
            "link-local, where the interface has another address of the family",
            true,
            WWAN,
            format!("[fe80::7]:{port}"),
            "wwan0 has no address to dial it from",
        ),
        (
            "with the number of another interface",
            true,
            ETH0,
            format!("[fe80::7%5]:{port}"),
            "on the link of another interface than eth0",
        ),
    ] {
        let host = FakeHost::default();
        host.hold("lo", WLAN, "127.0.0.1", 8)?;
        host.hold("wwan0", WWAN, "::1", 128)?;
        host.hold("eth0", ETH0, "10.0.0.1", 24)?;
        let mut rules = named(&["lo", "wwan0"])?;
        for rule in rules.iter_mut().take(1) {
            rule.used = lo_is_used;
        }
        let (a, _attachments) = listening("[::]:0", 1, &host, rules, Discovery::None)?;
        let dialed = timeout(QUIET, a.connect(&over(id, to.parse()?))).await;
        let failed = dialed
            .map_err(|_| format!("{what}: the dial went on"))?
            .err()
            .ok_or("linked")?;
        assert_eq!(failed.kind(), LinkErrorKind::Transport, "{what}");
        assert!(failed.to_string().contains(said), "{what}: {failed}");
        let packet = timeout(QUIET, there.recv_from(&mut [0; 2_048])).await;
        assert!(packet.is_err(), "{what}: {packet:?}");
    }
    Ok(())
}

/// Of the addresses of one interface, the one nearest to where the dial goes is where it
/// comes from: a peer on the subnet of one may have no way back to the other.
#[tokio::test]
async fn a_dial_comes_from_the_address_nearest_to_its_destination() -> TestResult {
    let host = FakeHost::default();
    host.hold_all("wlan0", WLAN, &[("10.0.0.1", 24), ("127.0.0.1", 8)])?;
    let (a, attachments) = attached(1, &host, Discovery::None)?;
    let BeaconEvent::AttachmentUp { routable, .. } = next(&attachments).await? else {
        return Err("not up".into());
    };
    let near = routable
        .iter()
        .filter_map(|addr| decode_addr(addr))
        .find(|addr| addr.ip().is_loopback())
        .ok_or("no address of loopback")?;
    let there = tokio::net::UdpSocket::bind("127.0.0.1:0").await?;
    let to = over(WLAN, there.local_addr()?);
    let mut datagram = [0; 2_048];
    let from = tokio::select! {
        dialed = a.connect(&to) => return Err(format!("{dialed:?}").into()),
        heard = timeout(PATIENCE, there.recv_from(&mut datagram)) => heard??.1,
    };
    assert_eq!(from, near);
    Ok(())
}

/// The machines of a fleet have interfaces nobody listed.
#[tokio::test]
async fn an_interface_no_rule_names_is_used_and_states_its_addresses() -> TestResult {
    let host = |ip| -> TestResult<FakeHost> {
        let host = FakeHost::default();
        host.hold("eth0", WLAN, ip, 24)?;
        Ok(host)
    };
    let (a_host, b_host) = (host("10.0.0.1")?, host("10.0.0.2")?);
    let start = |seed, host| listening("[::]:0", seed, host, Vec::new(), Discovery::None);
    let ((a, _a), (b, attachments)) = (start(1, &a_host)?, start(2, &b_host)?);
    let (attachment, stated) = up(&attachments).await?;
    assert_eq!(attachment, WLAN);
    assert_eq!(stated.ip().to_string(), "10.0.0.2");
    let to = over(WLAN, at_its_socket(stated));
    let (dialed, mut accepted) = linked(&a, &to, &b).await?;
    assert_eq!((dialed.attachment, accepted.attachment), (WLAN, WLAN));
    passes(&dialed, &mut accepted).await
}

/// Where the socket of an address this machine does not hold is.
fn at_its_socket(stated: SocketAddr) -> SocketAddr {
    SocketAddr::from(([127, 0, 0, 1], stated.port()))
}

#[tokio::test]
async fn an_interface_a_rule_leaves_out_has_no_socket_and_never_comes_up() -> TestResult {
    let host = FakeHost::default();
    host.hold("docker0", WLAN, "172.17.0.1", 16)?;
    host.hold("eth0", WWAN, "10.0.0.1", 24)?;
    host.refuse(&["docker0"], io::ErrorKind::AddrInUse);
    let mut docker = InterfaceRule::new("docker*".parse()?);
    docker.used = false;
    let (_transport, attachments) = listening("[::]:0", 1, &host, vec![docker], Discovery::None)?;
    assert_eq!(up(&attachments).await?.0, WWAN);
    attachments.rescan().await?;
    quiet(&attachments).await
}

#[tokio::test]
async fn an_attachment_comes_up_with_the_extra_cost_of_its_rule() -> TestResult {
    let host = FakeHost::on_both()?;
    let mut rules = named(&["wlan0", "wwan0"])?;
    for rule in rules.iter_mut().skip(1) {
        rule.extra_cost = ExtraCost::new(50)?;
    }
    let (_transport, attachments) = listening("[::]:0", 1, &host, rules, Discovery::None)?;
    for (id, cost) in [(WLAN, 0), (WWAN, 50)] {
        let event = next(&attachments).await?;
        let BeaconEvent::AttachmentUp {
            attachment,
            extra_cost,
            ..
        } = event
        else {
            return Err(format!("{event:?}").into());
        };
        assert_eq!((attachment, extra_cost), (id, ExtraCost::new(cost)?));
    }
    Ok(())
}

/// Both interfaces of a node are on the subnet of both of the other, as with a cable and
/// Wi-Fi into one LAN.
#[tokio::test]
async fn two_interfaces_on_one_segment_have_a_link_each_to_one_peer_side_by_side() -> TestResult {
    let host = |wired, wireless| -> TestResult<FakeHost> {
        let host = FakeHost::default();
        host.hold("eth0", WLAN, wired, 24)?;
        host.hold("wlan0", WWAN, wireless, 24)?;
        Ok(host)
    };
    let (a_host, b_host) = (host("10.0.0.1", "10.0.0.2")?, host("10.0.0.3", "10.0.0.4")?);
    let (a, b) = (on_both(1, &a_host).await?, on_both(2, &b_host).await?);
    let mut links = Vec::new();
    for id in [WLAN, WWAN] {
        let to = over(id, at_its_socket(b.at(id)?));
        let (dialed, accepted) = linked(&a.transport, &to, &b.transport).await?;
        assert_eq!((dialed.attachment, accepted.attachment), (id, id));
        links.push((dialed, accepted));
    }
    let peers: BTreeSet<_> = links.iter().map(|(dialed, _)| dialed.peer).collect();
    assert_eq!(peers.len(), 1);
    for (dialed, accepted) in &mut links {
        passes(dialed, accepted).await?;
        passes(accepted, dialed).await?;
    }
    Ok(())
}

/// Every machine has 127.0.0.1, so stated to another it would lead that one to itself.
#[tokio::test]
async fn loopback_accepts_and_dials_but_states_nothing_and_has_no_beacon_unless_named() -> TestResult
{
    let host = FakeHost::default();
    host.hold("lo", WLAN, "127.0.0.1", 8)?;
    let named_in_full = named(&["lo"])?;
    let any = named(&["l*"])?;
    for (rules, stated) in [(Vec::new(), 0), (any, 0), (named_in_full, 1)] {
        let told = Arc::new(Told::default());
        let by = by_interface(Kind::Lists(Arc::clone(&told)), Kind::Refused);
        let (a, attachments) = listening("[::]:0", 1, &host, rules.clone(), by)?;
        let event = next(&attachments).await?;
        let BeaconEvent::AttachmentUp {
            attachment,
            addrs,
            routable,
            ..
        } = event
        else {
            return Err(format!("{event:?}").into());
        };
        assert_eq!(attachment, WLAN);
        assert_eq!((addrs.len(), routable.len()), (stated, stated), "{rules:?}");
        assert_eq!(told.made().len(), stated, "{rules:?}");
        let (b, _attachments) = listening("[::]:0", 2, &host, rules, Discovery::None)?;
        let there = SocketAddr::from(([127, 0, 0, 1], b.local_addr().port()));
        let (dialed, mut accepted) = linked(&a, &over(WLAN, there), &b).await?;
        passes(&dialed, &mut accepted).await?;
    }
    Ok(())
}

#[tokio::test]
async fn a_node_on_every_address_has_one_port_on_each_interface_and_says_which() -> TestResult {
    let host = FakeHost::on_both()?;
    let node = on_both(1, &host).await?;
    let local = node.transport.local_addr();
    assert_eq!(local.ip().to_string(), "::");
    assert_ne!(local.port(), 0);
    host.lose("wlan0");
    node.attachments.rescan().await?;
    let _down = next(&node.attachments).await?;
    let_go(&node.transport).await?;
    host.hold("wlan0", WLAN, "127.0.0.1", 32)?;
    node.attachments.rescan().await?;
    let (_, back) = up(&node.attachments).await?;
    let ports = [back.port(), node.at(WLAN)?.port(), node.at(WWAN)?.port()];
    assert_eq!(ports, [local.port(); 3]);
    Ok(())
}

/// The address goes and comes back, on an interface with another number: the node listens
/// where it did.
#[tokio::test]
async fn a_node_on_one_address_is_on_the_interface_that_holds_it_and_on_no_other() -> TestResult {
    let host = FakeHost::on_both()?;
    let rules = named(&["wlan0", "wwan0", "usb0"])?;
    let start = |listen, rules| listening(listen, 1, &host, rules, Discovery::None);
    let (transport, attachments) = start("127.0.0.1:0", rules.clone())?;
    let local = transport.local_addr();
    assert_ne!(local.port(), 0);
    assert_eq!(up(&attachments).await?, (WLAN, local));
    quiet(&attachments).await?;

    let b = on_both(2, &host).await?;
    let to_unnamed = b.at(WLAN)?.into();
    let (dialed, _) = linked(&transport, &to_unnamed, &b.transport).await?;
    assert_eq!(dialed.attachment, WLAN, "the only one there is");
    drop(dialed);
    let elsewhere = transport.connect(&over(WWAN, b.at(WWAN)?)).await;
    assert!(elsewhere.is_err(), "dialed from an interface it is not on");

    host.lose("wlan0");
    attachments.rescan().await?;
    assert_eq!(
        next(&attachments).await?,
        BeaconEvent::AttachmentDown { attachment: WLAN }
    );
    host.hold("usb0", AttachmentId::from_raw(9), "127.0.0.1", 32)?;
    assert_eq!(
        up_again(&transport, &attachments).await?,
        (AttachmentId::from_raw(9), local),
        "it listens elsewhere"
    );
    Ok(())
}

#[tokio::test]
async fn a_node_on_an_address_no_interface_it_uses_holds_does_not_start() -> TestResult {
    let host = FakeHost::on_both()?;
    let mut unused = named(&["wlan0"])?;
    for rule in &mut unused {
        rule.used = false;
    }
    for (listen, rules) in [("10.9.9.9:0", Vec::new()), ("127.0.0.1:0", unused)] {
        let refused = listening(listen, 1, &host, rules, Discovery::None);
        let refused = refused.err().ok_or("started")?.to_string();
        let address = listen.trim_end_matches(":0");
        let said = format!("no interface this node uses holds the address {address}");
        assert!(refused.contains(&said), "{refused}");
    }
    Ok(())
}

/// The most handshakes a node has in progress on one attachment.
const HANDSHAKES: usize = 64;

/// Strangers send the first datagram of a dial to one interface and then nothing more, as
/// anyone on it can. Each takes a handshake until it has been idle for ten seconds.
#[tokio::test]
async fn dials_that_stall_on_one_interface_hold_up_no_dial_on_another() -> TestResult {
    let host = FakeHost::on_both()?;
    let (a, b) = (on_both(1, &host).await?, on_both(2, &host).await?);
    let crowded = b.at(WLAN)?;

    let nowhere = tokio::net::UdpSocket::bind("127.0.0.1:0").await?;
    let to_nowhere = nowhere.local_addr()?.into();
    let members = messaging_testkit::members(&[9])?;
    let stranger = QuinnTransport::bind("127.0.0.1:0".parse()?, [9; 32], &members)?;
    let mut dials: FuturesUnordered<_> = (0..HANDSHAKES)
        .map(|_| stranger.connect(&to_nowhere))
        .collect();
    let stalling = async {
        let mut silent = Vec::new();
        let mut datagram = [0; 2_048];
        while silent.len() < HANDSHAKES {
            let (len, _) = nowhere.recv_from(&mut datagram).await?;
            let from = tokio::net::UdpSocket::bind("127.0.0.1:0").await?;
            from.send_to(datagram.get(..len).ok_or("too long")?, crowded)
                .await?;
            silent.push(from);
        }
        Ok::<_, Box<dyn std::error::Error>>(silent)
    };
    let _silent = tokio::select! {
        silent = timeout(PATIENCE, stalling) => silent??,
        ended = dials.next() => return Err(format!("a dial to nowhere ended: {ended:?}").into()),
    };
    drop(dials);

    for (id, patience, reached) in [(WLAN, QUIET, false), (WWAN, PATIENCE, true)] {
        let to = over(id, b.at(id)?);
        let dialed = tokio::select! {
            dialed = timeout(patience, a.transport.connect(&to)) => dialed,
            accepted = accepting(&b.transport) => return Err(accepted.into()),
        };
        assert_eq!(dialed.is_ok_and(|link| link.is_ok()), reached, "{id:?}");
    }
    Ok(())
}

/// Accepts links until accepting fails, which it says.
async fn accepting(transport: &QuinnTransport) -> LinkError {
    let mut links = Vec::new();
    loop {
        match transport.accept().await {
            Ok(link) => links.push(link),
            Err(error) => return error,
        }
    }
}

const ALPN: &[u8] = b"mesh/4";
const PREAMBLE: u8 = 0x6d;

/// Node 2 as a raw endpoint, which has the TLS of a trusted node and does what the test says
/// with a dial.
fn raw_acceptor() -> TestResult<quinn::Endpoint> {
    let TlsConfigs { server, .. } =
        tls_configs([2; 32], &messaging_testkit::members(&[1, 2])?, ALPN)?;
    let crypto = quinn::crypto::rustls::QuicServerConfig::try_from(server)?;
    let server = quinn::ServerConfig::with_crypto(Arc::new(crypto));
    Ok(quinn::Endpoint::server(server, "127.0.0.1:0".parse()?)?)
}

/// Node 1 with an interface besides `wlan0` on the same segment, and the port of its socket
/// on `wlan0`.
async fn over_two_interfaces() -> TestResult<(QuinnTransport, Attachments, u16)> {
    let host = FakeHost::default();
    host.hold("wlan0", WLAN, "127.0.0.1", 8)?;
    host.hold("wwan0", WWAN, "127.0.0.2", 8)?;
    let (transport, attachments) = attached(1, &host, Discovery::None)?;
    let (first, at) = up(&attachments).await?;
    assert_eq!(first, WLAN);
    assert_eq!(up(&attachments).await?.0, WWAN);
    Ok((transport, attachments, at.port()))
}

/// The peer shows who it is and then nothing more gets through: the dial is made again,
/// and from the same interface, though the other has a way there.
#[tokio::test]
async fn a_dial_that_stalls_after_the_handshake_is_made_again_from_the_same_interface() -> TestResult
{
    let (transport, _attachments, port) = over_two_interfaces().await?;
    let acceptor = raw_acceptor()?;
    let to = over(WLAN, acceptor.local_addr()?);
    let accepting = async {
        let stalled = acceptor.accept().await.ok_or("no dial")?.await?;
        let connection = acceptor.accept().await.ok_or("no other dial")?.await?;
        let ports = [&stalled, &connection].map(|on| on.remote_address().port());
        let (mut send, recv) = connection.open_bi().await?;
        send.write_all(&[PREAMBLE]).await?;
        Ok::<_, Box<dyn std::error::Error>>((ports, stalled, connection, send, recv))
    };
    let (dialed, accepted) = tokio::join!(
        timeout(Duration::from_secs(40), transport.connect(&to)),
        timeout(Duration::from_secs(40), accepting)
    );
    assert_eq!(dialed??.attachment, WLAN);
    let (ports, ..) = accepted??;
    assert_eq!(ports, [port; 2], "dialed from the other interface");
    Ok(())
}

/// The peer has a link to the node and closes the dial. It would close another as well.
#[tokio::test]
async fn a_dial_that_its_peer_closes_is_not_made_again() -> TestResult {
    let (transport, _attachments, _) = over_two_interfaces().await?;
    let acceptor = raw_acceptor()?;
    let to = over(WLAN, acceptor.local_addr()?);
    let mut dials = 0;
    let closing = async {
        while let Some(dial) = acceptor.accept().await {
            dials += 1;
            dial.await?.close(1u32.into(), b"has one");
        }
        Ok::<_, Box<dyn std::error::Error>>(())
    };
    let failed = tokio::select! {
        dialed = timeout(PATIENCE, transport.connect(&to)) => dialed?.err().ok_or("a closed link was taken")?,
        closed = closing => return Err(format!("the acceptor ended: {closed:?}").into()),
    };
    assert!(failed.reached().is_some(), "{failed}");
    assert_eq!(dials, 1);
    Ok(())
}

#[tokio::test]
async fn an_interface_that_goes_takes_its_links_and_one_that_comes_back_takes_new_ones()
-> TestResult {
    let (host, elsewhere) = (FakeHost::on_both()?, FakeHost::on_both()?);
    let (a, b) = (on_both(1, &host).await?, on_both(2, &elsewhere).await?);
    let mut links = Vec::new();
    for id in [WLAN, WWAN] {
        let to = over(id, b.at(id)?);
        links.push(linked(&a.transport, &to, &b.transport).await?);
    }

    elsewhere.lose("wlan0");
    b.attachments.rescan().await?;
    assert_eq!(
        next(&b.attachments).await?,
        BeaconEvent::AttachmentDown { attachment: WLAN }
    );
    let_go(&b.transport).await?;
    quiet(&b.attachments).await?;
    let mut links = links.into_iter();
    let (mut wifi, wifi_at_b) = links.next().ok_or("no link")?;
    let (mut cell, _cell_at_b) = links.next().ok_or("no link")?;
    assert!(
        timeout(PATIENCE, wifi.receiver.recv()).await?.is_err(),
        "the link over the interface that went is up"
    );
    drop(wifi_at_b);
    assert!(
        timeout(QUIET, cell.receiver.recv()).await.is_err(),
        "the link over the other interface went too"
    );

    elsewhere.hold("wlan0", WLAN, "127.0.0.1", 32)?;
    let (attachment, there) = up_again(&b.transport, &b.attachments).await?;
    assert_eq!(attachment, WLAN);
    let (dialed, accepted) = linked(&a.transport, &over(WLAN, there), &b.transport).await?;
    assert_eq!(dialed.attachment, WLAN);
    assert_eq!(accepted.attachment, WLAN);
    Ok(())
}

/// Nobody answers the dial, so its end is heard by no one, and QUIC goes on waiting for a
/// late answer to it for longer than the address was away, with its interface or without.
#[tokio::test]
async fn an_address_that_went_in_the_middle_of_a_dial_is_up_again_soon_after_it_is_back()
-> TestResult {
    let nobody = UdpSocket::bind("127.0.0.1:0")?;
    let to_nobody = over(WLAN, nobody.local_addr()?);
    for other_address in [None, Some("10.0.0.9")] {
        let (host, elsewhere) = (FakeHost::on_both()?, FakeHost::on_both()?);
        let (a, b) = (on_both(1, &elsewhere).await?, on_both(2, &host).await?);
        let mut dial = std::pin::pin!(b.transport.connect(&to_nobody));
        assert!(timeout(QUIET, &mut dial).await.is_err());

        match other_address {
            Some(ip) => host.hold("wlan0", WLAN, ip, 32)?,
            None => host.lose("wlan0"),
        }
        b.attachments.rescan().await?;
        let _gone = next(&b.attachments).await?;
        assert!(timeout(QUIET, dial).await?.is_err());
        host.hold("wlan0", WLAN, "127.0.0.1", 32)?;
        assert_eq!(
            up_again(&b.transport, &b.attachments).await?,
            (WLAN, b.at(WLAN)?),
            "{other_address:?}"
        );
        for (from, to) in [(&a, &b), (&b, &a)] {
            let there = over(WLAN, to.at(WLAN)?);
            let (dialed, mut accepted) = linked(&from.transport, &there, &to.transport).await?;
            passes(&dialed, &mut accepted).await?;
        }
    }
    Ok(())
}

#[tokio::test]
async fn an_interface_is_reported_again_when_its_address_changes_and_not_before() -> TestResult {
    let host = FakeHost::on_both()?;
    let node = on_both(1, &host).await?;
    node.attachments.rescan().await?;
    quiet(&node.attachments).await?;
    host.hold("wlan0", WLAN, "10.0.0.9", 24)?;
    node.attachments.rescan().await?;
    let (attachment, addr) = up(&node.attachments).await?;
    assert_eq!(attachment, WLAN);
    assert_eq!(addr.ip().to_string(), "10.0.0.9");
    quiet(&node.attachments).await
}

/// An interface may hold more addresses than a node states. Those it used stay among the
/// ones it does as long as the interface holds them, wherever the new ones sort, so the
/// link at one goes on.
#[tokio::test]
async fn addresses_added_to_an_interface_end_no_link_at_one_it_had() -> TestResult {
    let (host, elsewhere) = (FakeHost::default(), FakeHost::default());
    host.hold("wlan0", WLAN, "127.0.0.1", 32)?;
    elsewhere.hold("wlan0", WLAN, "127.0.0.1", 32)?;
    let (a, b) = (
        on(1, &host, &[WLAN]).await?,
        on(2, &elsewhere, &[WLAN]).await?,
    );
    let (dialed, mut accepted) =
        linked(&a.transport, &over(WLAN, b.at(WLAN)?), &b.transport).await?;
    let more: Vec<_> = (1..=8).map(|host| format!("10.0.0.{host}")).collect();
    let mut held = vec![("127.0.0.1", 32)];
    for added in &more {
        held.push((added, 32));
        elsewhere.hold_all("wlan0", WLAN, &held)?;
        b.attachments.rescan().await?;
        let_go(&b.transport).await?;
        passes(&dialed, &mut accepted)
            .await
            .map_err(|error| format!("with {added}: {error}"))?;
    }
    while let Ok(event) = timeout(QUIET, b.attachments.recv()).await {
        let BeaconEvent::AttachmentUp { routable, .. } = event? else {
            return Err("the interface went".into());
        };
        assert!(routable.len() <= 7, "{routable:?}");
    }
    elsewhere.hold_all("wlan0", WLAN, held.get(1..).ok_or("none")?)?;
    b.attachments.rescan().await?;
    let mut dialed = dialed;
    assert!(timeout(PATIENCE, dialed.receiver.recv()).await?.is_err());
    Ok(())
}

/// The link-local address too: a second one that sorts before it takes nothing over.
#[tokio::test]
async fn a_link_local_address_stays_in_use_when_another_is_added() -> TestResult {
    let host = FakeHost::default();
    host.hold("eth0", WWAN, "fe80::5", 64)?;
    let (_transport, attachments) = attached(1, &host, Discovery::None)?;
    let _up = next(&attachments).await?;
    host.hold_all("eth0", WWAN, &[("fe80::5", 64), ("fe80::1", 64)])?;
    attachments.rescan().await?;
    quiet(&attachments).await?;
    host.hold("eth0", WWAN, "fe80::1", 64)?;
    attachments.rescan().await?;
    assert!(matches!(
        next(&attachments).await?,
        BeaconEvent::AttachmentUp { .. }
    ));
    Ok(())
}

/// The system may give the number of an interface that went to the next one: its links are
/// of the one that went, so they end with it.
#[tokio::test]
async fn a_number_that_is_now_another_interface_goes_down_before_it_comes_up() -> TestResult {
    let host = FakeHost::default();
    host.hold("wlan0", WLAN, "127.0.0.1", 32)?;
    let node = on(1, &host, &[WLAN]).await?;
    host.lose("wlan0");
    host.hold("wwan0", WLAN, "127.0.0.1", 32)?;
    node.attachments.rescan().await?;
    assert_eq!(
        next(&node.attachments).await?,
        BeaconEvent::AttachmentDown { attachment: WLAN }
    );
    let_go(&node.transport).await?;
    node.attachments.rescan().await?;
    assert_eq!(up(&node.attachments).await?.0, WLAN);
    quiet(&node.attachments).await
}

#[tokio::test]
async fn a_node_whose_every_socket_is_refused_does_not_start_and_says_what_is_missing() -> TestResult
{
    let host = FakeHost::on_both()?;
    host.refuse(&["wlan0", "wwan0"], io::ErrorKind::PermissionDenied);
    let refused = attached(1, &host, Discovery::None)
        .err()
        .ok_or("started")?
        .to_string();
    for needle in ["wlan0", "wwan0", "5.7", "CAP_NET_RAW"] {
        assert!(refused.contains(needle), "{needle}: {refused}");
    }
    Ok(())
}

#[tokio::test]
async fn an_interface_that_cannot_be_bound_leaves_the_others_working_and_is_said_once() -> TestResult
{
    let host = FakeHost::on_both()?;
    let a = on_both(1, &host).await?;
    let elsewhere = FakeHost::on_both()?;
    elsewhere.refuse(&["wwan0"], io::ErrorKind::PermissionDenied);
    let b = on(2, &elsewhere, &[WLAN]).await?;
    quiet(&b.attachments).await?;
    let to = over(WLAN, b.at(WLAN)?);
    let (dialed, mut accepted) = linked(&a.transport, &to, &b.transport).await?;

    let refused = b.attachments.rescan().await.err().ok_or("no error")?;
    let refused = refused.to_string();
    for needle in ["wwan0", "5.7", "CAP_NET_RAW"] {
        assert!(refused.contains(needle), "{needle}: {refused}");
    }
    assert!(!refused.contains("wlan0"), "{refused}");
    b.attachments.rescan().await?;
    quiet(&b.attachments).await?;
    passes(&dialed, &mut accepted).await?;

    elsewhere.allow();
    b.attachments.rescan().await?;
    assert_eq!(up(&b.attachments).await?.0, WWAN);
    passes(&dialed, &mut accepted).await
}

/// A rescan comes every other second: what stays wrong is said once, not each time.
#[tokio::test]
async fn a_socket_refused_while_the_node_runs_is_reported_once_and_tried_again() -> TestResult {
    let host = FakeHost::on_both()?;
    let node = on_both(1, &host).await?;
    host.lose("wlan0");
    node.attachments.rescan().await?;
    let _down = next(&node.attachments).await?;
    let_go(&node.transport).await?;
    host.refuse(&["wlan0"], io::ErrorKind::AddrInUse);
    host.hold("wlan0", WLAN, "127.0.0.1", 32)?;
    let refused = node.attachments.rescan().await.err().ok_or("no error")?;
    assert!(refused.to_string().contains("wlan0"), "{refused}");
    node.attachments.rescan().await?;
    quiet(&node.attachments).await?;
    host.allow();
    node.attachments.rescan().await?;
    assert_eq!(up(&node.attachments).await?.0, WLAN);
    Ok(())
}

/// A beacon that reads who is where from a list, writes addresses in its own way, and
/// numbers its attachment as it likes.
struct Lister {
    on: Attached,
    told: Arc<Told>,
}

#[derive(Default)]
struct Told {
    peer: Mutex<Option<(NodeId, SocketAddr)>>,
    news: Notify,
    sent: Mutex<Vec<(AttachmentId, Vec<u8>)>>,
    made: Mutex<Vec<Attached>>,
}

impl Told {
    fn find(&self, peer: NodeId, addr: SocketAddr) {
        *self.peer.lock().unwrap_or_else(PoisonError::into_inner) = Some((peer, addr));
        self.news.notify_one();
    }

    fn made(&self) -> Vec<Attached> {
        self.made
            .lock()
            .unwrap_or_else(PoisonError::into_inner)
            .clone()
    }
}

const ITS_OWN_NUMBER: AttachmentId = AttachmentId::from_raw(77);

impl Beacon for Lister {
    type Addr = SocketAddr;

    fn decode_addr(&self, _attachment: AttachmentId, bytes: &[u8]) -> Option<SocketAddr> {
        std::str::from_utf8(bytes).ok()?.parse().ok()
    }

    async fn send(&self, _attachment: AttachmentId, datagram: Vec<u8>) -> Result<(), LinkError> {
        self.told
            .sent
            .lock()
            .unwrap_or_else(PoisonError::into_inner)
            .push((self.on.attachment, datagram));
        Ok(())
    }

    async fn rescan(&self) -> Result<(), LinkError> {
        Ok(())
    }

    async fn recv(&self) -> Result<BeaconEvent, LinkError> {
        loop {
            let found = self
                .told
                .peer
                .lock()
                .map_err(|_| LinkError::new(LinkErrorKind::Closed))?
                .take();
            if let Some((peer, addr)) = found {
                return Ok(BeaconEvent::PeerFound {
                    attachment: ITS_OWN_NUMBER,
                    peer,
                    addrs: vec![addr.to_string().into_bytes()],
                });
            }
            self.told.news.notified().await;
        }
    }
}

/// How the beacon of an interface behaves.
enum Kind {
    Lists(Arc<Told>),
    Faults(Arc<Fault>),
    Floods(BeaconEvent, Arc<AtomicUsize>),
    Refused,
}

/// The beacon of one interface.
enum Each {
    Lists(Lister),
    Faults(Faulty),
    Floods(Flood),
}

impl Beacon for Each {
    type Addr = SocketAddr;

    fn decode_addr(&self, attachment: AttachmentId, bytes: &[u8]) -> Option<SocketAddr> {
        match self {
            Self::Lists(beacon) => beacon.decode_addr(attachment, bytes),
            Self::Faults(beacon) => beacon.decode_addr(attachment, bytes),
            Self::Floods(beacon) => beacon.decode_addr(attachment, bytes),
        }
    }

    async fn send(&self, attachment: AttachmentId, datagram: Vec<u8>) -> Result<(), LinkError> {
        match self {
            Self::Lists(beacon) => beacon.send(attachment, datagram).await,
            Self::Faults(beacon) => beacon.send(attachment, datagram).await,
            Self::Floods(beacon) => beacon.send(attachment, datagram).await,
        }
    }

    async fn rescan(&self) -> Result<(), LinkError> {
        match self {
            Self::Lists(beacon) => beacon.rescan().await,
            Self::Faults(beacon) => beacon.rescan().await,
            Self::Floods(beacon) => beacon.rescan().await,
        }
    }

    async fn recv(&self) -> Result<BeaconEvent, LinkError> {
        match self {
            Self::Lists(beacon) => beacon.recv().await,
            Self::Faults(beacon) => beacon.recv().await,
            Self::Floods(beacon) => beacon.recv().await,
        }
    }
}

/// One discovery, whose beacons on `WLAN` and on the other interface are as said.
fn by_interface(wifi: Kind, cell: Kind) -> Discovery {
    Discovery::custom(move |on: &Attached| {
        let kind = if on.attachment == WLAN { &wifi } else { &cell };
        match kind {
            Kind::Lists(told) => {
                told.made.lock().map_err(|_| "poisoned")?.push(on.clone());
                Ok(Each::Lists(Lister {
                    on: on.clone(),
                    told: Arc::clone(told),
                }))
            }
            Kind::Faults(fault) => Ok(Each::Faults(Faulty(Arc::clone(fault)))),
            Kind::Floods(event, asked) => Ok(Each::Floods(Flood {
                event: event.clone(),
                asked: Arc::clone(asked),
            })),
            Kind::Refused => Err("no modem"),
        }
    })
}

#[tokio::test]
async fn what_a_beacon_of_ones_own_finds_is_dialed_over_the_interface_it_was_made_for() -> TestResult
{
    let host = FakeHost::on_both()?;
    let b = on_both(2, &host).await?;
    let there = b.at(WWAN)?;
    let (wifi, cell) = (Arc::new(Told::default()), Arc::new(Told::default()));
    let by = by_interface(
        Kind::Lists(Arc::clone(&wifi)),
        Kind::Lists(Arc::clone(&cell)),
    );
    let (a, attachments) = attached(1, &host, by)?;
    for (id, name, told) in [(WLAN, "wlan0", &wifi), (WWAN, "wwan0", &cell)] {
        let (attachment, here) = up(&attachments).await?;
        assert_eq!(attachment, id);
        let made = told.made();
        let [on] = made.as_slice() else {
            return Err(format!("made for {made:?}").into());
        };
        assert_eq!(on.attachment, id);
        assert_eq!(
            (on.interface.as_str(), on.addrs.as_slice()),
            (name, &[here][..])
        );
    }

    cell.find(NodeId::from_raw(2), there);
    let found = next(&attachments).await?;
    let BeaconEvent::PeerFound {
        attachment, addrs, ..
    } = found
    else {
        return Err(format!("{found:?}").into());
    };
    assert_eq!(attachment, WWAN, "not the number the beacon made up");
    let to = addrs
        .first()
        .and_then(|addr| attachments.decode_addr(attachment, addr))
        .ok_or("an address the node cannot dial")?;
    let (dialed, _accepted) = linked(&a, &to, &b.transport).await?;
    assert_eq!(dialed.attachment, WWAN);

    attachments.send(WLAN, b"wlan".to_vec()).await?;
    attachments.send(WWAN, b"wwan".to_vec()).await?;
    quiet(&attachments).await?;
    for (told, sent) in [
        (&wifi, (WLAN, b"wlan".to_vec())),
        (&cell, (WWAN, b"wwan".to_vec())),
    ] {
        assert_eq!(*told.sent.lock().map_err(|_| "poisoned")?, [sent]);
    }
    Ok(())
}

/// No interface is of more use than another, so one without a beacon stops nothing, and a
/// node that could make none anywhere would find nobody.
#[tokio::test]
async fn a_beacon_that_cannot_be_made_is_said_once_and_stops_the_start_only_if_none_can()
-> TestResult {
    let (host, told) = (FakeHost::on_both()?, Arc::new(Told::default()));
    let lists = Kind::Lists(Arc::clone(&told));
    let (_transport, attachments) = attached(1, &host, by_interface(lists, Kind::Refused))?;
    for _ in 0..2 {
        let _up = up(&attachments).await?;
    }
    let said = attachments.rescan().await.err().ok_or("no error")?;
    let said = said.to_string();
    assert!(
        said.contains("wwan0") && said.contains("no modem") && !said.contains("wlan0"),
        "{said}"
    );
    attachments.rescan().await?;
    told.find(NodeId::from_raw(2), "10.0.0.2:7300".parse()?);
    assert!(matches!(
        next(&attachments).await?,
        BeaconEvent::PeerFound { attachment, .. } if attachment == WLAN
    ));
    let refused = attached(1, &host, by_interface(Kind::Refused, Kind::Refused));
    let refused = refused.err().ok_or("started")?.to_string();
    for needle in ["wlan0", "wwan0", "no modem"] {
        assert!(refused.contains(needle), "{needle}: {refused}");
    }
    Ok(())
}

/// Finds a peer once, at the addresses `at`, and reads those that are text alone.
struct Finds(Mutex<Vec<Vec<u8>>>);

impl Beacon for Finds {
    type Addr = SocketAddr;

    fn decode_addr(&self, _attachment: AttachmentId, bytes: &[u8]) -> Option<SocketAddr> {
        std::str::from_utf8(bytes).ok()?.parse().ok()
    }

    async fn send(&self, _attachment: AttachmentId, _datagram: Vec<u8>) -> Result<(), LinkError> {
        Ok(())
    }

    async fn rescan(&self) -> Result<(), LinkError> {
        Ok(())
    }

    async fn recv(&self) -> Result<BeaconEvent, LinkError> {
        let addrs = self
            .0
            .lock()
            .map(|mut at| std::mem::take(&mut *at))
            .unwrap_or_default();
        if addrs.is_empty() {
            return std::future::pending().await;
        }
        Ok(BeaconEvent::PeerFound {
            attachment: ITS_OWN_NUMBER,
            peer: NodeId::from_raw(2),
            addrs,
        })
    }
}

/// Where a node on `wlan0` alone dials a peer that a `Finds` finds at `at`: each address it
/// is told of, and what it makes of it.
async fn found_at(at: Vec<Vec<u8>>) -> TestResult<Vec<Option<QuicAddr>>> {
    let host = FakeHost::default();
    host.hold("wlan0", WLAN, "127.0.0.1", 32)?;
    let finds = Discovery::custom(move |_: &Attached| Ok::<_, &str>(Finds(Mutex::new(at.clone()))));
    let (_transport, attachments) = attached(1, &host, finds)?;
    loop {
        if let BeaconEvent::PeerFound {
            attachment, addrs, ..
        } = next(&attachments).await?
        {
            let made = addrs
                .iter()
                .map(|at| attachments.decode_addr(attachment, at));
            return Ok(made.collect());
        }
    }
}

/// The bytes of the second address are one in the way of the node itself. That the beacon
/// reads none in them is the last word. It is handed on, to be counted with the others.
#[tokio::test]
async fn an_address_its_own_beacon_cannot_read_is_dialed_nowhere() -> TestResult {
    let there: SocketAddr = "127.0.0.1:7300".parse()?;
    let at = vec![there.to_string().into_bytes(), encode_addr(there)];
    assert_eq!(found_at(at).await?, [Some(over(WLAN, there)), None]);
    Ok(())
}

/// A link-local address says nothing without its interface, and that is the one the beacon
/// was made for.
#[tokio::test]
async fn a_link_local_address_is_dialed_on_the_interface_it_was_found_on() -> TestResult {
    let at = vec![b"[fe80::1%7]:7300".to_vec(), b"[fe80::1]:7300".to_vec()];
    let expected = Some(over(WLAN, "[fe80::1]:7300".parse()?));
    assert_eq!(found_at(at).await?, [expected, expected]);
    Ok(())
}

#[tokio::test]
async fn a_beacon_is_gone_with_its_interface_and_made_again_when_the_address_changes() -> TestResult
{
    let host = FakeHost::on_both()?;
    let told = Arc::new(Told::default());
    let elsewhere = Kind::Lists(Arc::new(Told::default()));
    let by = by_interface(elsewhere, Kind::Lists(Arc::clone(&told)));
    let (_transport, attachments) = attached(1, &host, by)?;
    for _ in 0..2 {
        let _up = up(&attachments).await?;
    }
    quiet(&attachments).await?;
    host.hold("wlan0", WLAN, "10.0.0.8", 24)?;
    attachments.rescan().await?;
    let _wlan = up(&attachments).await?;
    assert_eq!(told.made().len(), 1, "made again for another interface");
    host.hold("wwan0", WWAN, "10.0.0.9", 24)?;
    attachments.rescan().await?;
    let (_, here) = up(&attachments).await?;
    quiet(&attachments).await?;
    assert_eq!(
        told.made().last().map(|on| on.addrs.clone()),
        Some(vec![here])
    );
    host.lose("wwan0");
    attachments.rescan().await?;
    let _down = next(&attachments).await?;
    told.find(NodeId::from_raw(2), here);
    quiet(&attachments).await?;
    assert_eq!(
        Arc::strong_count(&told),
        2,
        "the test and the maker hold it: a beacon outlived its interface"
    );
    Ok(())
}

#[derive(Debug, Clone, Copy, PartialEq, Eq)]
enum Asked {
    Rescan,
    Send,
    Recv,
}

/// What a beacon that does one thing wrong was asked, and what lets it go on.
struct Fault {
    of: Asked,
    /// It answers with an error at once, never the same one, or else not before it is let
    /// go.
    fails: AtomicBool,
    asked: Mutex<Vec<(Asked, Vec<u8>)>>,
    let_go: Notify,
}

impl Fault {
    fn new(of: Asked, fails: bool) -> Arc<Self> {
        Arc::new(Self {
            of,
            fails: AtomicBool::new(fails),
            asked: Mutex::default(),
            let_go: Notify::new(),
        })
    }

    async fn ask(&self, what: Asked, datagram: Vec<u8>) -> Result<(), LinkError> {
        let turn = {
            let mut asked = self.asked.lock().unwrap_or_else(PoisonError::into_inner);
            asked.push((what, datagram));
            asked.len()
        };
        if what != self.of {
            return Ok(());
        }
        if self.fails.load(Ordering::Relaxed) {
            let error = format!("no modem, try {turn}");
            return Err(LinkError::with_source(LinkErrorKind::Transport, error));
        }
        self.let_go.notified().await;
        Ok(())
    }

    /// The datagrams of what it was asked to do that it does wrong.
    fn asked(&self) -> Vec<Vec<u8>> {
        let asked = self.asked.lock().unwrap_or_else(PoisonError::into_inner);
        asked
            .iter()
            .filter(|(what, _)| *what == self.of)
            .map(|(_, datagram)| datagram.clone())
            .collect()
    }
}

struct Faulty(Arc<Fault>);

impl Beacon for Faulty {
    type Addr = SocketAddr;

    fn decode_addr(&self, _attachment: AttachmentId, bytes: &[u8]) -> Option<SocketAddr> {
        decode_addr(bytes)
    }

    async fn send(&self, _attachment: AttachmentId, datagram: Vec<u8>) -> Result<(), LinkError> {
        self.0.ask(Asked::Send, datagram).await
    }

    async fn rescan(&self) -> Result<(), LinkError> {
        self.0.ask(Asked::Rescan, Vec::new()).await
    }

    async fn recv(&self) -> Result<BeaconEvent, LinkError> {
        self.0.ask(Asked::Recv, Vec::new()).await?;
        std::future::pending().await
    }
}

/// A node on both interfaces: `fault` is what discovers on `wwan0`, and `told` hears what is
/// announced on `wlan0`.
async fn beside(
    fault: &Arc<Fault>,
    told: &Arc<Told>,
    host: &FakeHost,
) -> TestResult<(QuinnTransport, Attachments)> {
    let by = by_interface(
        Kind::Lists(Arc::clone(told)),
        Kind::Faults(Arc::clone(fault)),
    );
    let (transport, attachments) = attached(1, host, by)?;
    for _ in 0..2 {
        let _up = up(&attachments).await?;
    }
    quiet(&attachments).await?;
    Ok((transport, attachments))
}

#[tokio::test]
async fn a_beacon_that_never_ends_a_rescan_keeps_no_interface_from_being_followed() -> TestResult {
    let (host, told) = (FakeHost::on_both()?, Arc::new(Told::default()));
    let fault = Fault::new(Asked::Rescan, false);
    let (_transport, attachments) = beside(&fault, &told, &host).await?;
    for _ in 0..3 {
        timeout(PATIENCE, attachments.rescan()).await??;
        quiet(&attachments).await?;
    }
    assert_eq!(fault.asked().len(), 1, "asked again before it answered");
    host.lose("wlan0");
    timeout(PATIENCE, attachments.rescan()).await??;
    assert_eq!(
        next(&attachments).await?,
        BeaconEvent::AttachmentDown { attachment: WLAN }
    );
    host.lose("wwan0");
    timeout(PATIENCE, attachments.rescan()).await??;
    assert_eq!(
        next(&attachments).await?,
        BeaconEvent::AttachmentDown { attachment: WWAN }
    );
    quiet(&attachments).await?;
    assert_eq!(
        Arc::strong_count(&fault),
        2,
        "the test and the maker hold it: a beacon outlived its interface"
    );
    Ok(())
}

/// What waits behind the announcement in hand is the newest one alone.
#[tokio::test]
async fn a_beacon_that_never_ends_a_send_holds_up_no_other_and_keeps_one_waiting() -> TestResult {
    let (host, told) = (FakeHost::on_both()?, Arc::new(Told::default()));
    let fault = Fault::new(Asked::Send, false);
    let (_transport, attachments) = beside(&fault, &told, &host).await?;
    for turn in 0..5 {
        for on in [WWAN, WLAN] {
            timeout(PATIENCE, attachments.send(on, vec![turn])).await??;
        }
        quiet(&attachments).await?;
    }
    let sent = told.sent.lock().map_err(|_| "poisoned")?.clone();
    assert_eq!(sent, [0, 1, 2, 3, 4].map(|turn| (WLAN, vec![turn])));
    assert_eq!(fault.asked(), [[0]]);
    for _ in 0..3 {
        fault.let_go.notify_one();
        quiet(&attachments).await?;
    }
    assert_eq!(fault.asked(), [[0], [4]]);

    attachments.send(WWAN, vec![5]).await?;
    quiet(&attachments).await?;
    host.lose("wwan0");
    attachments.rescan().await?;
    let _down = next(&attachments).await?;
    quiet(&attachments).await?;
    assert_eq!(
        Arc::strong_count(&fault),
        2,
        "the test and the maker hold it: a beacon outlived its interface"
    );
    Ok(())
}

/// It is asked once for each rescan, not again and again, and what is wrong is said once.
#[tokio::test]
async fn a_beacon_that_always_fails_is_reported_once_and_asked_at_the_pace_of_the_rescans()
-> TestResult {
    for of in [Asked::Rescan, Asked::Send, Asked::Recv] {
        let (host, told) = (FakeHost::on_both()?, Arc::new(Told::default()));
        let fault = Fault::new(of, true);
        let (_transport, attachments) = beside(&fault, &told, &host).await?;
        let mut said = Vec::new();
        for turn in 0..5 {
            for on in [WWAN, WLAN] {
                attachments.send(on, vec![turn]).await?;
            }
            said.extend(attachments.rescan().await.err());
            quiet(&attachments).await?;
        }
        let [said] = said.as_slice() else {
            return Err(format!("{of:?}: {said:?}").into());
        };
        for needle in ["wwan0", "no modem"] {
            assert!(said.to_string().contains(needle), "{needle}: {said}");
        }
        let asked = fault.asked().len();
        assert!((5..=6).contains(&asked), "{of:?}: asked {asked} times");
        let sent = told.sent.lock().map_err(|_| "poisoned")?.len();
        assert_eq!(sent, 5, "{of:?}");
        host.lose("wlan0");
        attachments.rescan().await?;
        assert_eq!(
            next(&attachments).await?,
            BeaconEvent::AttachmentDown { attachment: WLAN },
            "{of:?}"
        );
    }
    Ok(())
}

type Change<'a> = &'a dyn Fn();

/// The error of each of them reads differently each time. What one interface says does not
/// repeat what another said, and what works again and then fails is news.
#[tokio::test]
async fn a_problem_is_said_by_interface_and_again_only_after_it_was_gone() -> TestResult {
    let host = FakeHost::on_both()?;
    let (wifi, cell) = (
        Fault::new(Asked::Send, false),
        Fault::new(Asked::Send, true),
    );
    let by = by_interface(
        Kind::Faults(Arc::clone(&wifi)),
        Kind::Faults(Arc::clone(&cell)),
    );
    let (_transport, attachments) = attached(1, &host, by)?;
    for _ in 0..2 {
        let _up = up(&attachments).await?;
    }
    let works = |fault: &Fault| {
        fault.fails.store(false, Ordering::Relaxed);
        fault.let_go.notify_one();
    };
    let fails = |fault: &Fault| {
        fault.fails.store(true, Ordering::Relaxed);
        fault.let_go.notify_one();
    };
    let turns: [(&str, Change<'_>, &[&str]); 7] = [
        ("wwan fails", &|| works(&wifi), &["wwan0"]),
        ("the same", &|| works(&wifi), &[]),
        ("wlan fails too", &|| fails(&wifi), &["wlan0"]),
        ("the same", &|| (), &[]),
        ("wwan works", &|| works(&cell), &[]),
        ("wwan fails again", &|| fails(&cell), &["wwan0"]),
        ("the same", &|| (), &[]),
    ];
    for (turn, (what, change, expected)) in turns.into_iter().enumerate() {
        change();
        for on in [WLAN, WWAN] {
            attachments.send(on, vec![u8::try_from(turn)?]).await?;
        }
        quiet(&attachments).await?;
        let said = attachments.rescan().await.err();
        let said = said.map(|said| said.to_string()).unwrap_or_default();
        for interface in ["wlan0", "wwan0"] {
            assert_eq!(
                said.contains(interface),
                expected.contains(&interface),
                "{turn}, {what}: {said:?}"
            );
        }
    }
    Ok(())
}

/// While the interfaces cannot be listed nothing is known of the rest, so what was said
/// before is no news afterwards.
#[tokio::test]
async fn a_problem_is_not_said_again_because_the_interfaces_could_not_be_listed() -> TestResult {
    let host = FakeHost::on_both()?;
    let node = on_both(1, &host).await?;
    host.refuse(&["wlan0"], io::ErrorKind::AddrInUse);
    host.hold("wlan0", WLAN, "::1", 128)?;
    let said = node.attachments.rescan().await.err().ok_or("no error")?;
    assert!(said.to_string().contains("wlan0"), "{said}");
    host.unlisted.store(true, Ordering::Relaxed);
    let said = node.attachments.rescan().await.err().ok_or("no error")?;
    assert!(
        said.to_string().contains("cannot list the interfaces")
            && !said.to_string().contains("wlan0"),
        "{said}"
    );
    node.attachments.rescan().await?;
    host.unlisted.store(false, Ordering::Relaxed);
    node.attachments.rescan().await?;
    host.unlisted.store(true, Ordering::Relaxed);
    assert!(node.attachments.rescan().await.is_err());
    Ok(())
}

/// More than a beacon that is always ready is heard between two rescans.
const TOO_OFTEN: usize = 10_000;

/// Says the same event whenever it is asked, and nothing once it was asked `TOO_OFTEN`.
struct Flood {
    event: BeaconEvent,
    asked: Arc<AtomicUsize>,
}

impl Beacon for Flood {
    type Addr = SocketAddr;

    fn decode_addr(&self, _attachment: AttachmentId, bytes: &[u8]) -> Option<SocketAddr> {
        decode_addr(bytes)
    }

    async fn send(&self, _attachment: AttachmentId, _datagram: Vec<u8>) -> Result<(), LinkError> {
        Ok(())
    }

    async fn rescan(&self) -> Result<(), LinkError> {
        Ok(())
    }

    async fn recv(&self) -> Result<BeaconEvent, LinkError> {
        if self.asked.fetch_add(1, Ordering::Relaxed) >= TOO_OFTEN {
            return std::future::pending().await;
        }
        Ok(self.event.clone())
    }
}

/// One thread runs the node, the beacon of the other interface and the test. The events are one the node
/// has no use for from a beacon of an embedder, and two it hands on.
#[tokio::test]
async fn a_beacon_that_always_has_an_event_is_heard_at_a_pace_and_holds_up_no_other() -> TestResult
{
    let found = NodeId::from_raw(2);
    for (event, handed_on) in [
        (
            BeaconEvent::AttachmentDown {
                attachment: ITS_OWN_NUMBER,
            },
            false,
        ),
        (
            BeaconEvent::PeerFound {
                attachment: ITS_OWN_NUMBER,
                peer: NodeId::from_raw(777),
                addrs: Vec::new(),
            },
            true,
        ),
        (
            BeaconEvent::Datagram {
                attachment: ITS_OWN_NUMBER,
                bytes: vec![1; 100],
            },
            true,
        ),
    ] {
        let case = format!("{event:?}");
        let (host, told) = (FakeHost::on_both()?, Arc::new(Told::default()));
        let asked = Arc::new(AtomicUsize::new(0));
        let by = by_interface(
            Kind::Lists(Arc::clone(&told)),
            Kind::Floods(event, Arc::clone(&asked)),
        );
        let (_transport, attachments) = attached(1, &host, by)?;
        let mut turns = Vec::new();
        for _ in 0..2 {
            told.find(found, "10.0.0.2:7300".parse()?);
            let before = asked.load(Ordering::Relaxed);
            let (mut heard, mut of_wlan) = (0, None);
            while let Ok(event) = timeout(QUIET, attachments.recv()).await {
                match event? {
                    BeaconEvent::PeerFound { peer, .. } if peer == found => of_wlan = Some(heard),
                    BeaconEvent::AttachmentUp { .. } => {}
                    _ => heard += 1,
                }
            }
            let after = asked.load(Ordering::Relaxed) - before;
            assert!(
                (100..TOO_OFTEN / 2).contains(&after),
                "{case}: asked {after} times"
            );
            assert_eq!(heard, if handed_on { after } else { 0 }, "{case}");
            let waited = of_wlan.ok_or_else(|| format!("{case}: wlan0 was not heard"))?;
            assert!(waited <= 10, "{case}: wlan0 waited behind {waited} events");
            turns.push(after);
            attachments.rescan().await?;
        }
        assert_eq!(turns.first(), turns.last(), "{case}");
    }
    Ok(())
}

/// A beacon of an application, on a port that only one socket can have.
struct OnOnePort(tokio::net::UdpSocket);

impl Beacon for OnOnePort {
    type Addr = SocketAddr;

    fn decode_addr(&self, _: AttachmentId, bytes: &[u8]) -> Option<SocketAddr> {
        decode_addr(bytes)
    }

    async fn send(&self, _: AttachmentId, _: Vec<u8>) -> Result<(), LinkError> {
        Ok(())
    }

    async fn rescan(&self) -> Result<(), LinkError> {
        Ok(())
    }

    async fn recv(&self) -> Result<BeaconEvent, LinkError> {
        let _ = self.0.recv_from(&mut [0; 100]).await;
        std::future::pending().await
    }
}

/// The beacon of before is gone, and its port free, when the one for the new address is made.
#[tokio::test]
async fn a_beacon_with_a_port_of_its_own_is_made_again_when_the_address_changes() -> TestResult {
    let port = UdpSocket::bind("127.0.0.1:0")?.local_addr()?.port();
    let made = Arc::new(AtomicUsize::new(0));
    let counted = Arc::clone(&made);
    let by = Discovery::custom(move |_: &Attached| {
        let socket = UdpSocket::bind(("127.0.0.1", port))?;
        socket.set_nonblocking(true)?;
        let socket = tokio::net::UdpSocket::from_std(socket)?;
        counted.fetch_add(1, Ordering::Relaxed);
        Ok::<_, io::Error>(OnOnePort(socket))
    });
    let host = FakeHost::default();
    host.hold("eth0", WLAN, "10.0.0.1", 24)?;
    let (_transport, attachments) = listening("0.0.0.0:0", 1, &host, Vec::new(), by)?;
    next(&attachments).await?;
    quiet(&attachments).await?;
    host.hold("eth0", WLAN, "10.0.0.2", 24)?;
    attachments.rescan().await?;
    assert_eq!(made.load(Ordering::Relaxed), 2);
    Ok(())
}

/// One interface takes the address that another had, which gets a new one: the beacon at the
/// address of before is gone by then, whichever of the two is looked at first.
#[tokio::test]
async fn a_beacon_is_made_at_an_address_that_moved_between_interfaces() -> TestResult {
    let port = UdpSocket::bind("127.0.0.1:0")?.local_addr()?.port();
    for (here, there) in [("10.0.0.2", "10.0.0.3"), ("10.0.0.3", "10.0.0.1")] {
        let by = Discovery::custom(move |on: &Attached| {
            let last = on.addrs.iter().find_map(|addr| match addr.ip() {
                IpAddr::V4(ip) => Some(ip.octets()[3]),
                IpAddr::V6(_) => None,
            });
            let ip = Ipv4Addr::new(127, 0, 0, last.unwrap_or(1));
            let socket = UdpSocket::bind((ip, port))?;
            socket.set_nonblocking(true)?;
            Ok::<_, io::Error>(OnOnePort(tokio::net::UdpSocket::from_std(socket)?))
        });
        let host = FakeHost::default();
        host.hold("eth0", WLAN, "10.0.0.1", 24)?;
        host.hold("eth1", WWAN, "10.0.0.2", 24)?;
        let (_transport, attachments) = listening("0.0.0.0:0", 1, &host, Vec::new(), by)?;
        next(&attachments).await?;
        next(&attachments).await?;
        quiet(&attachments).await?;
        host.hold("eth0", WLAN, here, 24)?;
        host.hold("eth1", WWAN, there, 24)?;
        attachments.rescan().await?;
    }
    Ok(())
}

/// A dial is heard on its interface as it begins, before there is a link.
#[tokio::test]
async fn a_dial_that_begins_is_heard_on_its_interface_before_the_link() -> TestResult {
    let host = FakeHost::default();
    host.hold("wlan0", WLAN, "127.0.0.1", 32)?;
    let named = || named(&["wlan0"]);
    let (a, _a) = listening("127.0.0.1:0", 1, &host, named()?, Discovery::None)?;
    let (b, _b) = listening("127.0.0.1:0", 2, &host, named()?, Discovery::None)?;
    assert!(timeout(QUIET, b.knocked()).await.is_err(), "nobody dialed");
    let heard = AtomicBool::new(false);
    let to = over(WLAN, b.local_addr());
    let (dialed, accepted, on) = tokio::join!(
        timeout(PATIENCE, a.connect(&to)),
        async {
            let link = timeout(PATIENCE, b.accept()).await;
            (link, heard.load(Ordering::Relaxed))
        },
        async {
            let on = timeout(PATIENCE, b.knocked()).await;
            heard.store(true, Ordering::Relaxed);
            on
        }
    );
    dialed??;
    let (link, was_heard) = accepted;
    link??;
    assert_eq!((on?, was_heard), (WLAN, true));
    assert!(timeout(QUIET, b.knocked()).await.is_err(), "heard twice");
    Ok(())
}

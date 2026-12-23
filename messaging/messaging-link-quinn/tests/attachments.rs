//! A node on several networks: a socket for each interface, which says which network a
//! link is on, and beacons that belong to a network. The host is made up: its
//! interfaces hold addresses of loopback and come, go and change when the test says so,
//! and a socket bound to one is a plain socket on its address. What the system does with
//! a socket bound to a device is in devices.rs.

use std::collections::BTreeMap;
use std::io;
use std::net::{SocketAddr, UdpSocket};
use std::sync::atomic::{AtomicBool, AtomicUsize, Ordering};
use std::sync::{Arc, Mutex, PoisonError};
use std::time::Duration;

use futures_util::StreamExt;
use futures_util::stream::FuturesUnordered;
use messaging_link::{
    AttachmentId, Beacon, BeaconEvent, Link, LinkError, LinkErrorKind, LinkReceiver, NetworkName,
    NodeId, Transport,
};
use messaging_link_quinn::{
    Attached, Attachment, Attachments, Coverage, Discovery, Host, Interface, InterfaceAddress,
    Network, Over, QuicAddr, QuinnConfig, QuinnTransport, addresses, decode_addr, encode_addr,
};
use messaging_link_tls::{TlsConfigs, tls_configs};
use tokio::sync::Notify;
use tokio::time::timeout;

type TestResult<T = ()> = Result<T, Box<dyn std::error::Error>>;

const PATIENCE: Duration = Duration::from_secs(5);
const QUIET: Duration = Duration::from_millis(300);
const WLAN: AttachmentId = AttachmentId::from_raw(3);
const WWAN: AttachmentId = AttachmentId::from_raw(5);

/// By the name of an interface, its number and its addresses.
type Held = BTreeMap<String, (u32, Vec<InterfaceAddress>)>;

/// The interfaces of a host. A socket on the name in `refused` is refused, and one on an
/// address this machine does not hold is on 127.0.0.1.
#[derive(Clone, Default)]
struct FakeHost {
    interfaces: Arc<Mutex<Held>>,
    refused: Arc<Mutex<Option<(String, io::ErrorKind)>>>,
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
        let held = vec![InterfaceAddress {
            ip: ip.parse()?,
            prefix,
        }];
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

    fn refuse(&self, refused: Option<(&str, io::ErrorKind)>) {
        *self.refused.lock().unwrap_or_else(PoisonError::into_inner) =
            refused.map(|(name, kind)| (name.to_owned(), kind));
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
                // Its addresses are loopback's, which are routable on loopback alone.
                loopback: true,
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
            Some((name, kind)) if *name == on.interface.name => Err((*kind).into()),
            _ if addr.ip().is_loopback() => UdpSocket::bind(addr),
            _ => UdpSocket::bind(("127.0.0.1", addr.port())),
        }
    }
}

fn name(text: &str) -> TestResult<NetworkName> {
    Ok(NetworkName::new(text)?)
}

/// The networks of a node and how it discovers them, those not named not at all.
type Discovered = (Vec<Network>, BTreeMap<NetworkName, Discovery>);

/// `radio` on wlan0 and `wan` on wwan0, each discovered as said.
fn networks(radio: Discovery, wan: Discovery) -> TestResult<Discovered> {
    let network = |text, interface: &str| -> TestResult<Network> {
        let mut network = Network::new(name(text)?);
        network.interfaces = vec![interface.parse()?];
        Ok(network)
    };
    Ok((
        vec![network("radio", "wlan0")?, network("wan", "wwan0")?],
        BTreeMap::from([(name("radio")?, radio), (name("wan")?, wan)]),
    ))
}

struct Node {
    transport: QuinnTransport,
    attachments: Attachments,
    /// Where each network reaches the node.
    at: BTreeMap<NetworkName, SocketAddr>,
}

fn attached(
    seed: u8,
    host: &FakeHost,
    (networks, discovery): Discovered,
) -> TestResult<(QuinnTransport, Attachments)> {
    let members = messaging_testkit::members(&[1, 2])?;
    let (transport, listening) = QuinnTransport::listening(
        "[::]:0".parse()?,
        [seed; 32],
        &members,
        &QuinnConfig::default(),
        Coverage::Networks(networks),
        host.clone(),
    )?;
    let of = |network| discovery.get(&network).cloned();
    let attachments = listening.discovered(|network| of(network).unwrap_or(Discovery::None))?;
    Ok((transport, attachments))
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

async fn up(attachments: &Attachments) -> TestResult<(AttachmentId, NetworkName, SocketAddr)> {
    let event = next(attachments).await?;
    let BeaconEvent::AttachmentUp {
        attachment,
        network,
        routable,
        ..
    } = event
    else {
        return Err(format!("expected AttachmentUp, got {event:?}").into());
    };
    let [addr] = routable.as_slice() else {
        return Err(format!("{routable:?}").into());
    };
    Ok((attachment, network, decode_addr(addr).ok_or("no address")?))
}

/// A node with seed `seed` on both networks, which nothing discovers.
async fn on_both(seed: u8, host: &FakeHost) -> TestResult<Node> {
    let coverage = networks(Discovery::None, Discovery::None)?;
    let (transport, attachments) = attached(seed, host, coverage)?;
    let mut at = BTreeMap::new();
    for expected in [(WLAN, name("radio")?), (WWAN, name("wan")?)] {
        let (attachment, network, addr) = up(&attachments).await?;
        assert_eq!((attachment, network), expected);
        at.insert(network, addr);
    }
    Ok(Node {
        transport,
        attachments,
        at,
    })
}

fn place<S, R>(link: &Link<S, R>) -> (Option<AttachmentId>, NetworkName) {
    (link.attachment, link.network)
}

#[tokio::test]
async fn a_link_has_the_network_and_the_attachment_of_the_socket_it_came_up_on_at_both_ends()
-> TestResult {
    let host = FakeHost::on_both()?;
    let (a, b) = (on_both(1, &host).await?, on_both(2, &host).await?);
    for (text, attachment) in [("radio", WLAN), ("wan", WWAN)] {
        let network = name(text)?;
        let there = *b.at.get(&network).ok_or("b is not on it")?;
        for over in [Over::Network(network), Over::Attachment(attachment)] {
            let to = QuicAddr { over, addr: there };
            let (dialed, accepted) = tokio::join!(
                timeout(PATIENCE, a.transport.connect(&to)),
                timeout(PATIENCE, b.transport.accept())
            );
            let expected = (Some(attachment), network);
            assert_eq!(place(&dialed??), expected, "dialed over {over:?}");
            assert_eq!(
                place(&accepted??),
                expected,
                "accepted, dialed over {over:?}"
            );
        }
    }
    Ok(())
}

/// The address would be reached over the other network, so what refuses the dial is that
/// no interface of the network named has a way there.
#[tokio::test]
async fn an_address_is_dialed_over_an_interface_of_its_network_or_not_at_all() -> TestResult {
    let host = FakeHost::on_both()?;
    let b = on_both(2, &host).await?;
    let only_wan = FakeHost::default();
    only_wan.hold("wwan0", WWAN, "::1", 128)?;
    let (a, _attachments) = attached(1, &only_wan, networks(Discovery::None, Discovery::None)?)?;
    let there = *b.at.get(&name("wan")?).ok_or("b is not on it")?;
    for (over, reached) in [
        (Over::Network(name("radio")?), false),
        (Over::Attachment(WLAN), false),
        (Over::Network(NetworkName::DEFAULT), false),
        (Over::Network(name("wan")?), true),
    ] {
        let to = QuicAddr { over, addr: there };
        let (dialed, _) = tokio::join!(
            timeout(PATIENCE, a.connect(&to)),
            timeout(QUIET, b.transport.accept())
        );
        assert_eq!(dialed?.is_ok(), reached, "{over:?}");
    }
    Ok(())
}

/// Of two interfaces of one network, the one whose subnet holds the address goes first,
/// though the other has the lower number.
#[tokio::test]
async fn an_address_is_dialed_over_the_interface_whose_subnet_holds_it() -> TestResult {
    let coverage = || -> TestResult<Discovered> {
        let mut network = Network::new(name("wire")?);
        network.interfaces = vec!["eth0".parse()?, "eth1".parse()?];
        Ok((vec![network], BTreeMap::new()))
    };
    let host = FakeHost::default();
    host.hold("eth0", WLAN, "10.0.0.1", 24)?;
    host.hold("eth1", WWAN, "127.0.0.1", 8)?;
    let (a, _held) = attached(1, &host, coverage()?)?;
    let elsewhere = FakeHost::default();
    elsewhere.hold("eth0", WLAN, "127.0.0.1", 8)?;
    let (b, attachments) = attached(2, &elsewhere, coverage()?)?;
    let (_, _, there) = up(&attachments).await?;
    let to = QuicAddr::on(name("wire")?, there);
    let (dialed, _accepted) = tokio::join!(
        timeout(PATIENCE, a.connect(&to)),
        timeout(PATIENCE, b.accept())
    );
    assert_eq!(dialed??.attachment, Some(WWAN));
    Ok(())
}

/// The most handshakes a node has in progress on one network.
const HANDSHAKES: usize = 64;

/// Strangers send the first datagram of a dial to one network and then nothing more, as
/// anyone on it can. Each takes a handshake until it has been idle for ten seconds.
#[tokio::test]
async fn dials_that_stall_on_one_network_hold_up_no_dial_on_another() -> TestResult {
    let host = FakeHost::on_both()?;
    let (a, b) = (on_both(1, &host).await?, on_both(2, &host).await?);
    let at = |text| -> TestResult<(NetworkName, SocketAddr)> {
        let network = name(text)?;
        Ok((network, *b.at.get(&network).ok_or("b is not on it")?))
    };
    let (_, radio) = at("radio")?;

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
            from.send_to(datagram.get(..len).ok_or("too long")?, radio)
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

    for (text, patience, reached) in [("radio", QUIET, false), ("wan", PATIENCE, true)] {
        let (network, there) = at(text)?;
        let to = QuicAddr::on(network, there);
        let dialed = tokio::select! {
            dialed = timeout(patience, a.transport.connect(&to)) => dialed,
            accepted = accepting(&b.transport) => return Err(accepted.into()),
        };
        assert_eq!(dialed.is_ok_and(|link| link.is_ok()), reached, "{text}");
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

/// Node 1 on one network over two interfaces, and the port of its socket on the one it
/// dials from first.
async fn over_two_interfaces() -> TestResult<(QuinnTransport, Attachments, u16)> {
    let host = FakeHost::default();
    host.hold("wlan0", WLAN, "127.0.0.1", 32)?;
    host.hold("wlan1", WWAN, "10.0.0.1", 24)?;
    let mut radio = Network::new(name("radio")?);
    radio.interfaces = vec!["wlan0".parse()?, "wlan1".parse()?];
    let (transport, attachments) = attached(1, &host, (vec![radio], BTreeMap::new()))?;
    let (first, _, at) = up(&attachments).await?;
    assert_eq!(first, WLAN);
    up(&attachments).await?;
    Ok((transport, attachments, at.port()))
}

/// The peer shows who it is over the first interface and then nothing more gets through:
/// that path is no good, and the other may be.
#[tokio::test]
async fn a_dial_that_stalls_after_the_handshake_is_made_from_the_next_interface() -> TestResult {
    let (transport, _attachments, first) = over_two_interfaces().await?;
    let acceptor = raw_acceptor()?;
    let to = QuicAddr::on(name("radio")?, acceptor.local_addr()?);
    let accepting = async {
        let mut stalled = Vec::new();
        loop {
            let connection = acceptor.accept().await.ok_or("no dial")?.await?;
            if connection.remote_address().port() == first {
                stalled.push(connection);
                continue;
            }
            let (mut send, recv) = connection.open_bi().await?;
            send.write_all(&[PREAMBLE]).await?;
            return Ok::<_, Box<dyn std::error::Error>>((stalled.len(), connection, send, recv));
        }
    };
    let (dialed, accepted) = tokio::join!(
        timeout(Duration::from_secs(40), transport.connect(&to)),
        timeout(Duration::from_secs(40), accepting)
    );
    let link = dialed??;
    assert_eq!(place(&link), (Some(WWAN), name("radio")?));
    let (stalled, ..) = accepted??;
    assert!(stalled > 0, "the first interface was not dialed from");
    Ok(())
}

/// The peer has a link to the node and closes the dial. It would close one from the other
/// interface as well.
#[tokio::test]
async fn a_dial_that_its_peer_closes_is_not_made_from_the_next_interface() -> TestResult {
    let (transport, _attachments, _) = over_two_interfaces().await?;
    let acceptor = raw_acceptor()?;
    let to = QuicAddr::on(name("radio")?, acceptor.local_addr()?);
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
    for text in ["radio", "wan"] {
        let to = QuicAddr::on(
            name(text)?,
            *b.at.get(&name(text)?).ok_or("b is not on it")?,
        );
        let (dialed, accepted) = tokio::join!(a.transport.connect(&to), b.transport.accept());
        links.push((dialed?, accepted?));
    }

    elsewhere.lose("wlan0");
    b.attachments.rescan().await?;
    assert_eq!(
        next(&b.attachments).await?,
        BeaconEvent::AttachmentDown { attachment: WLAN }
    );
    quiet(&b.attachments).await?;
    let mut links = links.into_iter();
    let (mut radio, _radio_at_b) = links.next().ok_or("no link")?;
    let (mut wan, _wan_at_b) = links.next().ok_or("no link")?;
    assert!(
        timeout(PATIENCE, radio.receiver.recv()).await?.is_err(),
        "the link over the interface that went is up"
    );
    assert!(
        timeout(QUIET, wan.receiver.recv()).await.is_err(),
        "the link over the other interface went too"
    );

    elsewhere.hold("wlan0", WLAN, "127.0.0.1", 32)?;
    b.attachments.rescan().await?;
    let (attachment, network, there) = up(&b.attachments).await?;
    assert_eq!((attachment, network), (WLAN, name("radio")?));
    let to = QuicAddr::on(network, there);
    let (dialed, accepted) = tokio::join!(
        timeout(PATIENCE, a.transport.connect(&to)),
        timeout(PATIENCE, b.transport.accept())
    );
    assert_eq!(place(&dialed??), (Some(WLAN), network));
    assert_eq!(place(&accepted??), (Some(WLAN), network));
    Ok(())
}

#[tokio::test]
async fn an_interface_is_reported_again_when_its_address_changes_and_not_before() -> TestResult {
    let host = FakeHost::on_both()?;
    let node = on_both(1, &host).await?;
    node.attachments.rescan().await?;
    quiet(&node.attachments).await?;
    host.hold("wlan0", WLAN, "::1", 128)?;
    node.attachments.rescan().await?;
    let (attachment, network, addr) = up(&node.attachments).await?;
    assert_eq!((attachment, network), (WLAN, name("radio")?));
    assert_eq!(addr.ip().to_string(), "::1");
    quiet(&node.attachments).await
}

/// Its links are of the network it left, so they end with it.
#[tokio::test]
async fn an_interface_that_moves_to_another_network_goes_down_before_it_comes_up() -> TestResult {
    let ranged = |text, range: &str| -> TestResult<Network> {
        let mut network = Network::new(name(text)?);
        network.interfaces = vec![range.parse()?];
        Ok(network)
    };
    let host = FakeHost::default();
    host.hold("wlan0", WLAN, "127.0.0.1", 32)?;
    let coverage = vec![ranged("one", "wlan0")?, ranged("two", "wwan0")?];
    let (_transport, attachments) = attached(1, &host, (coverage, BTreeMap::new()))?;
    assert_eq!(up(&attachments).await?.1, name("one")?);
    host.lose("wlan0");
    host.hold("wwan0", WLAN, "127.0.0.1", 32)?;
    attachments.rescan().await?;
    assert_eq!(
        next(&attachments).await?,
        BeaconEvent::AttachmentDown { attachment: WLAN }
    );
    attachments.rescan().await?;
    let (attachment, network, _) = up(&attachments).await?;
    assert_eq!((attachment, network), (WLAN, name("two")?));
    Ok(())
}

#[tokio::test]
async fn a_refused_socket_stops_the_start_and_says_what_is_missing() -> TestResult {
    let host = FakeHost::on_both()?;
    host.refuse(Some(("wwan0", io::ErrorKind::PermissionDenied)));
    let coverage = networks(Discovery::None, Discovery::None)?;
    let refused = attached(1, &host, coverage)
        .err()
        .ok_or("started")?
        .to_string();
    for needle in ["wwan0", "wan", "5.7", "CAP_NET_RAW"] {
        assert!(refused.contains(needle), "{needle}: {refused}");
    }
    assert!(!refused.contains("wlan0"), "{refused}");
    Ok(())
}

/// A rescan comes every other second: what stays wrong is said once, not each time.
#[tokio::test]
async fn a_socket_refused_while_the_node_runs_is_reported_once_and_tried_again() -> TestResult {
    let host = FakeHost::on_both()?;
    let node = on_both(1, &host).await?;
    host.lose("wlan0");
    node.attachments.rescan().await?;
    let _down = next(&node.attachments).await?;
    host.refuse(Some(("wlan0", io::ErrorKind::AddrInUse)));
    host.hold("wlan0", WLAN, "127.0.0.1", 32)?;
    let refused = node.attachments.rescan().await.err().ok_or("no error")?;
    assert!(refused.to_string().contains("wlan0"), "{refused}");
    node.attachments.rescan().await?;
    quiet(&node.attachments).await?;
    host.refuse(None);
    node.attachments.rescan().await?;
    assert_eq!(up(&node.attachments).await?.0, WLAN);
    Ok(())
}

#[tokio::test]
async fn an_interface_on_two_networks_stops_the_start_and_names_both() -> TestResult {
    let host = FakeHost::on_both()?;
    let mut overlapping = Vec::new();
    for (text, pattern) in [("one", "wlan0"), ("two", "wwan0")] {
        let mut network = Network::new(name(text)?);
        network.interfaces = vec![pattern.parse()?];
        overlapping.push(network);
    }
    if let Some(network) = overlapping.last_mut() {
        network.addresses = vec!["127.0.0.0/8".parse()?];
    }
    let ranged = Interface {
        index: 9,
        name: "wlan0".to_owned(),
        loopback: false,
        multicast: true,
        addresses: vec![InterfaceAddress {
            ip: "127.0.0.1".parse()?,
            prefix: 8,
        }],
    };
    let refused = attached_on(ranged, &host, overlapping)
        .err()
        .ok_or("started")?
        .to_string();
    for needle in ["wlan0", "one", "two"] {
        assert!(refused.contains(needle), "{needle}: {refused}");
    }
    Ok(())
}

/// A host with one interface, `only`, whose sockets are those of `host`.
struct With(Interface, FakeHost);

impl Host for With {
    fn interfaces(&self) -> io::Result<Vec<Interface>> {
        Ok(vec![self.0.clone()])
    }

    fn binds(&self, on: &Attachment, listen: SocketAddr) -> Vec<SocketAddr> {
        self.1.binds(on, listen)
    }

    fn bind(&self, on: &Attachment, addr: SocketAddr) -> io::Result<UdpSocket> {
        self.1.bind(on, addr)
    }
}

fn attached_on(
    only: Interface,
    host: &FakeHost,
    networks: Vec<Network>,
) -> TestResult<(QuinnTransport, Attachments)> {
    let (transport, listening) = QuinnTransport::listening(
        "[::]:0".parse()?,
        [1; 32],
        &messaging_testkit::members(&[1, 2])?,
        &QuinnConfig::default(),
        Coverage::Networks(networks),
        With(only, host.clone()),
    )?;
    Ok((transport, listening.discovered(|_| Discovery::None)?))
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

fn listing(told: &Arc<Told>) -> Discovery {
    let told = Arc::clone(told);
    Discovery::custom(move |on: &Attached| {
        told.made.lock().map_err(|_| "poisoned")?.push(on.clone());
        Ok::<_, &str>(Lister {
            on: on.clone(),
            told: Arc::clone(&told),
        })
    })
}

#[tokio::test]
async fn what_a_beacon_of_ones_own_finds_is_dialed_over_the_interface_it_was_made_for() -> TestResult
{
    let host = FakeHost::on_both()?;
    let b = on_both(2, &host).await?;
    let there = *b.at.get(&name("wan")?).ok_or("b is not on it")?;
    let told = Arc::new(Told::default());
    let coverage = networks(Discovery::None, listing(&told))?;
    let (a, attachments) = attached(1, &host, coverage)?;
    let _radio = up(&attachments).await?;
    let (_, network, here) = up(&attachments).await?;
    let made = told.made();
    let [on] = made.as_slice() else {
        return Err(format!("made for {made:?}").into());
    };
    assert_eq!((on.attachment, on.network), (WWAN, network));
    assert_eq!(
        (on.interface.as_str(), on.addrs.as_slice()),
        ("wwan0", &[here][..])
    );

    told.find(NodeId::from_raw(2), there);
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
    let (dialed, _accepted) = tokio::join!(
        timeout(PATIENCE, a.connect(&to)),
        timeout(PATIENCE, b.transport.accept())
    );
    assert_eq!(place(&dialed??), (Some(WWAN), network));

    attachments.send(WLAN, b"radio".to_vec()).await?;
    attachments.send(WWAN, b"wan".to_vec()).await?;
    quiet(&attachments).await?;
    let sent = told.sent.lock().map_err(|_| "poisoned")?.clone();
    assert_eq!(sent, [(WWAN, b"wan".to_vec())]);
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

/// Where a node over `coverage` dials a peer that a `Finds` finds at `at`: each address it
/// is told of, and what it makes of it.
async fn found_at(coverage: Coverage, at: Vec<Vec<u8>>) -> TestResult<Vec<Option<QuicAddr>>> {
    let (_transport, listening) = QuinnTransport::listening(
        "[::]:0".parse()?,
        [1; 32],
        &messaging_testkit::members(&[1, 2])?,
        &QuinnConfig::default(),
        coverage,
        FakeHost::on_both()?,
    )?;
    let finds = Discovery::custom(move |_: &Attached| Ok::<_, &str>(Finds(Mutex::new(at.clone()))));
    let attachments = listening.discovered(|_| finds.clone())?;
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
    let (listed, _) = networks(Discovery::None, Discovery::None)?;
    let only_radio = listed.into_iter().take(1).collect();
    for (coverage, over) in [
        (Coverage::Networks(only_radio), WLAN),
        (Coverage::AnyInterface, AttachmentId::from_raw(0)),
    ] {
        let read = QuicAddr {
            over: Over::Attachment(over),
            addr: there,
        };
        assert_eq!(found_at(coverage, at.clone()).await?, [Some(read), None]);
    }
    Ok(())
}

/// A link-local address says nothing without its interface. With a list of networks that
/// is the one the beacon was made for; without a list only the address says which.
#[tokio::test]
async fn a_link_local_address_keeps_the_interface_it_was_found_on() -> TestResult {
    let at = vec![b"[fe80::1%7]:7300".to_vec(), b"[fe80::1]:7300".to_vec()];
    let every_interface = AttachmentId::from_raw(0);
    let unlisted = found_at(Coverage::AnyInterface, at.clone()).await?;
    let read = |over, addr: &str| -> TestResult<Option<QuicAddr>> {
        let (over, addr) = (Over::Attachment(over), addr.parse()?);
        Ok(Some(QuicAddr { over, addr }))
    };
    let expected = [
        read(every_interface, "[fe80::1%7]:7300")?,
        read(every_interface, "[fe80::1]:7300")?,
    ];
    assert_eq!(unlisted, expected);
    let (listed, _) = networks(Discovery::None, Discovery::None)?;
    let only_radio = listed.into_iter().take(1).collect();
    let expected = read(WLAN, "[fe80::1]:7300")?;
    let listed = found_at(Coverage::Networks(only_radio), at).await?;
    assert_eq!(listed, [expected, expected]);
    Ok(())
}

#[tokio::test]
async fn a_beacon_is_gone_with_its_interface_and_made_again_when_the_address_changes() -> TestResult
{
    let host = FakeHost::on_both()?;
    let told = Arc::new(Told::default());
    let coverage = networks(Discovery::None, listing(&told))?;
    let (_transport, attachments) = attached(1, &host, coverage)?;
    for _ in 0..2 {
        let _up = up(&attachments).await?;
    }
    quiet(&attachments).await?;
    host.hold("wlan0", WLAN, "::1", 128)?;
    attachments.rescan().await?;
    let _radio = up(&attachments).await?;
    assert_eq!(told.made().len(), 1, "made again for another interface");
    host.hold("wwan0", WWAN, "127.0.0.1", 32)?;
    attachments.rescan().await?;
    let (_, _, here) = up(&attachments).await?;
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

fn faulty(fault: &Arc<Fault>) -> Discovery {
    let fault = Arc::clone(fault);
    Discovery::custom(move |_: &Attached| Ok::<_, &str>(Faulty(Arc::clone(&fault))))
}

/// A node on both networks: `fault` is what discovers `wan`, and `told` hears what is
/// announced on `radio`.
async fn beside(
    fault: &Arc<Fault>,
    told: &Arc<Told>,
    host: &FakeHost,
) -> TestResult<(QuinnTransport, Attachments)> {
    let (transport, attachments) = attached(1, host, networks(listing(told), faulty(fault))?)?;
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
        for needle in ["wwan0", "wan", "no modem"] {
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

/// The error of each of them reads differently each time. What one network says does not
/// repeat what another said, and what works again and then fails is news.
#[tokio::test]
async fn a_problem_is_said_by_network_and_again_only_after_it_was_gone() -> TestResult {
    let host = FakeHost::on_both()?;
    let (on_radio, on_wan) = (
        Fault::new(Asked::Send, false),
        Fault::new(Asked::Send, true),
    );
    let coverage = networks(faulty(&on_radio), faulty(&on_wan))?;
    let (_transport, attachments) = attached(1, &host, coverage)?;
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
        ("wan fails", &|| works(&on_radio), &["wwan0"]),
        ("the same", &|| works(&on_radio), &[]),
        ("radio fails too", &|| fails(&on_radio), &["wlan0"]),
        ("the same", &|| (), &[]),
        ("wan works", &|| works(&on_wan), &[]),
        ("wan fails again", &|| fails(&on_wan), &["wwan0"]),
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
    host.refuse(Some(("wlan0", io::ErrorKind::AddrInUse)));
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

/// One thread runs the node, the other network and the test. The events are one the node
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
        let flood = {
            let asked = Arc::clone(&asked);
            Discovery::custom(move |_: &Attached| {
                Ok::<_, &str>(Flood {
                    event: event.clone(),
                    asked: Arc::clone(&asked),
                })
            })
        };
        let (_transport, attachments) = attached(1, &host, networks(listing(&told), flood)?)?;
        let mut turns = Vec::new();
        for _ in 0..2 {
            told.find(found, "10.0.0.2:7300".parse()?);
            let before = asked.load(Ordering::Relaxed);
            let (mut heard, mut of_radio) = (0, None);
            while let Ok(event) = timeout(QUIET, attachments.recv()).await {
                match event? {
                    BeaconEvent::PeerFound { peer, .. } if peer == found => of_radio = Some(heard),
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
            let waited = of_radio.ok_or_else(|| format!("{case}: radio was not heard"))?;
            assert!(waited <= 10, "{case}: radio waited behind {waited} events");
            turns.push(after);
            attachments.rescan().await?;
        }
        assert_eq!(turns.first(), turns.last(), "{case}");
    }
    Ok(())
}

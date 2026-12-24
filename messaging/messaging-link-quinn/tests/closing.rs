//! What a node does with a socket it is done with. Where a filter watches the sockets of a
//! machine, as security software on macOS does, closing one that heard of two peers or more
//! waits a second for the filter, unless the socket was ended a moment before. So a socket
//! is ended first and closed a little later. The host is made up and writes down when a
//! node ends and closes a socket; the clock is that of tokio, stopped.

use std::collections::BTreeSet;
use std::future::{Future, poll_fn};
use std::io;
use std::net::{IpAddr, Ipv6Addr, SocketAddr, UdpSocket};
use std::os::fd::AsRawFd;
use std::sync::{Arc, Mutex, MutexGuard, PoisonError};
use std::task::Poll;
use std::time::Duration;

use messaging_link::{AttachmentId, Beacon, BeaconEvent, Transport};
use messaging_link_quinn::{
    Attachment, Attachments, Closes, Discovery, Host, Interface, InterfaceAddress, InterfaceRule,
    Listening, QuinnConfig, QuinnTransport, ThisHost,
};
use nix::net::if_::{InterfaceFlags, if_nametoindex};
use socket2::{Domain, Socket, Type};
use tokio::time::timeout;

type TestResult<T = ()> = Result<T, Box<dyn std::error::Error>>;

/// A socket ended this little before is not closed yet.
const AT_ONCE: Duration = Duration::from_millis(1);
/// All that ended together are closed after this, however many they are.
const A_WHILE: Duration = Duration::from_millis(150);
const PATIENCE: Duration = Duration::from_secs(5);
/// A node with nothing to do takes far fewer turns than this in that time.
const MOST_TURNS: usize = 10_000;

#[derive(Default)]
struct Seen {
    interfaces: Vec<Interface>,
    at_once: bool,
    ended: BTreeSet<i32>,
    closed: BTreeSet<i32>,
}

#[derive(Clone, Default)]
struct Watching(Arc<Mutex<Seen>>);

impl Watching {
    fn seen(&self) -> MutexGuard<'_, Seen> {
        self.0.lock().unwrap_or_else(PoisonError::into_inner)
    }

    /// How many sockets were ended, and how many of them were closed.
    fn count(&self) -> (usize, usize) {
        let seen = self.seen();
        (seen.ended.len(), seen.closed.len())
    }

    fn hold(&self, name: &str, addresses: &[&str]) -> TestResult {
        let held = |ip: &&str| {
            Ok(InterfaceAddress {
                ip: ip.parse()?,
                prefix: 128,
            })
        };
        let on = Interface {
            index: loopback()?.as_raw(),
            name: name.to_owned(),
            loopback: true,
            multicast: true,
            addresses: addresses.iter().map(held).collect::<TestResult<_>>()?,
        };
        self.seen().interfaces = vec![on];
        Ok(())
    }

    fn lose(&self) {
        self.seen().interfaces.clear();
    }
}

impl Host for Watching {
    fn interfaces(&self) -> io::Result<Vec<Interface>> {
        Ok(self.seen().interfaces.clone())
    }

    fn binds(&self, _on: &Attachment, listen: SocketAddr) -> Vec<SocketAddr> {
        vec![listen]
    }

    fn bind(&self, _on: &Attachment, _addr: SocketAddr) -> io::Result<UdpSocket> {
        UdpSocket::bind("127.0.0.1:0")
    }

    fn end(&self, socket: &UdpSocket) -> Closes {
        let mut seen = self.seen();
        assert!(seen.ended.insert(socket.as_raw_fd()), "ended twice");
        if seen.at_once {
            Closes::AtOnce
        } else {
            ThisHost.end(socket);
            Closes::SoonAfter
        }
    }

    fn close(&self, socket: UdpSocket) {
        let mut seen = self.seen();
        assert!(
            seen.ended.contains(&socket.as_raw_fd()),
            "closed before it was ended"
        );
        assert!(seen.closed.insert(socket.as_raw_fd()), "closed twice");
    }
}

/// The interface the system flags loopback: the beacons are real and need one that exists.
fn loopback() -> TestResult<AttachmentId> {
    let entry = nix::ifaddrs::getifaddrs()?
        .find(|entry| entry.flags.contains(InterfaceFlags::IFF_LOOPBACK))
        .ok_or("no loopback interface")?;
    Ok(AttachmentId::from_raw(if_nametoindex(
        entry.interface_name.as_str(),
    )?))
}

fn free_port() -> io::Result<u16> {
    Ok(UdpSocket::bind("[::]:0")?.local_addr()?.port())
}

struct Node {
    transport: QuinnTransport,
    attachments: Attachments,
    listening: Listening,
}

/// A node on `wlan0`, which it names in full since it is flagged loopback.
fn node(host: &Watching, discovery: Discovery) -> TestResult<Node> {
    let (transport, listening) = QuinnTransport::listening(
        "[::]:0".parse()?,
        [1; 32],
        &messaging_testkit::members(&[1, 2])?,
        &QuinnConfig::default(),
        vec![InterfaceRule::new("wlan0".parse()?)],
        host.clone(),
    )?;
    let attachments = listening.discovered(discovery)?;
    Ok(Node {
        transport,
        attachments,
        listening,
    })
}

/// What the node hears within `time`, as it goes on.
async fn during(time: Duration, node: &Node) -> TestResult<Vec<BeaconEvent>> {
    let mut heard = Vec::new();
    let hearing = async {
        loop {
            tokio::select! {
                event = node.attachments.recv() => heard.push(event),
                link = node.transport.accept() => drop(link),
            }
        }
    };
    assert!(timeout(time, hearing).await.is_err());
    Ok(heard.into_iter().collect::<Result<_, _>>()?)
}

/// The receiver and the sender of the beacon, and the QUIC socket.
#[tokio::test(start_paused = true)]
async fn the_sockets_of_an_interface_that_goes_are_ended_at_once_and_closed_a_little_later()
-> TestResult {
    let host = Watching::default();
    host.hold("wlan0", &["fe80::1"])?;
    let node = node(&host, Discovery::LinkLocal { port: free_port()? })?;
    during(A_WHILE, &node).await?;
    assert_eq!(host.count(), (0, 0));
    host.lose();
    node.attachments.rescan().await?;
    during(AT_ONCE, &node).await?;
    assert_eq!(
        host.count(),
        (3, 0),
        "closed while the filter still held them"
    );
    during(A_WHILE, &node).await?;
    assert_eq!(host.count(), (3, 3));
    Ok(())
}

/// Where a close never waits, a socket is held no longer than the node needs it.
#[tokio::test(start_paused = true)]
async fn a_socket_that_closes_at_once_is_closed_with_what_used_it() -> TestResult {
    let host = Watching::default();
    host.seen().at_once = true;
    host.hold("wlan0", &["fe80::1"])?;
    let node = node(&host, Discovery::LinkLocal { port: free_port()? })?;
    during(A_WHILE, &node).await?;
    host.lose();
    node.attachments.rescan().await?;
    during(AT_ONCE, &node).await?;
    assert_eq!(host.count(), (3, 3));
    Ok(())
}

/// The beacon hears and sends by the interface, whatever addresses that has.
#[tokio::test(start_paused = true)]
async fn an_interface_that_changes_an_address_keeps_its_beacon() -> TestResult {
    let host = Watching::default();
    host.hold("wlan0", &["fe80::1", "10.0.0.1"])?;
    let node = node(&host, Discovery::LinkLocal { port: free_port()? })?;
    during(A_WHILE, &node).await?;
    for held in [
        &["fe80::1"][..],
        &["fe80::1", "10.0.0.2"],
        &["fe80::2", "10.0.0.2"],
    ] {
        host.hold("wlan0", held)?;
        node.attachments.rescan().await?;
        let heard = during(A_WHILE, &node).await?;
        assert!(
            matches!(heard.as_slice(), [BeaconEvent::AttachmentUp { .. }]),
            "{held:?}: {heard:?}"
        );
        assert_eq!(host.count(), (0, 0), "{held:?}");
    }
    host.hold("wlan0", &["10.0.0.2"])?;
    node.attachments.rescan().await?;
    during(A_WHILE, &node).await?;
    assert_eq!(
        host.count(),
        (2, 2),
        "no link-local address is left to be found at"
    );
    Ok(())
}

#[tokio::test(start_paused = true)]
async fn an_interface_that_comes_back_has_a_beacon_while_the_old_one_is_still_ending() -> TestResult
{
    let host = Watching::default();
    host.hold("wlan0", &["fe80::1"])?;
    let port = free_port()?;
    let node = node(&host, Discovery::LinkLocal { port })?;
    during(A_WHILE, &node).await?;
    host.lose();
    node.attachments.rescan().await?;
    during(AT_ONCE, &node).await?;
    host.hold("wlan0", &["fe80::1"])?;
    node.attachments.rescan().await?;
    assert_eq!(host.count(), (3, 0));
    let heard = during(AT_ONCE, &node).await?;
    assert!(
        matches!(heard.as_slice(), [BeaconEvent::AttachmentUp { .. }]),
        "{heard:?}"
    );
    during(A_WHILE, &node).await?;
    assert_eq!(host.count(), (3, 3), "the new ones stay");
    Ok(())
}

/// What still holds a socket, as a connection that waits to be forgotten does, does not
/// keep the node from its end.
#[tokio::test(start_paused = true)]
async fn the_sockets_of_a_node_that_ended_are_all_closed_within_a_while() -> TestResult {
    let host = Watching::default();
    host.hold("wlan0", &["fe80::1"])?;
    let node = node(&host, Discovery::LinkLocal { port: free_port()? })?;
    during(A_WHILE, &node).await?;
    let sockets = node.listening.sockets();
    drop(node.attachments);
    let _held = node.transport;
    timeout(2 * A_WHILE, sockets.close()).await?;
    assert_eq!(host.count(), (3, 3));
    Ok(())
}

/// On macOS a socket that was ended can always be read, and reads as nothing, which neither
/// the beacon nor QUIC may take for a datagram. The dial nobody answers goes on sending. The
/// clock of tokio goes on only while no task has anything to do, so where one reads on and
/// on the time never passes, and it is the count of its turns that ends the test.
#[tokio::test(start_paused = true)]
async fn a_node_that_goes_on_after_its_sockets_were_closed_is_at_rest() -> TestResult {
    let host = Watching::default();
    host.hold("wlan0", &["fe80::1", "127.0.0.1"])?;
    let node = node(&host, Discovery::LinkLocal { port: free_port()? })?;
    let nobody = UdpSocket::bind("127.0.0.1:0")?;
    let to_nobody = node
        .transport
        .over(loopback()?, &nobody.local_addr()?.into());
    let mut dial = std::pin::pin!(node.transport.connect(&to_nobody));
    let _up = tokio::select! {
        heard = during(A_WHILE, &node) => heard?,
        dialed = &mut dial => return Err(format!("{dialed:?}").into()),
    };
    let mut going_on = std::pin::pin!(async {
        tokio::select! {
            ((), heard) = async {
                tokio::join!(node.listening.sockets().close(), during(PATIENCE, &node))
            } => heard,
            dialed = dial => Err(format!("{dialed:?}").into()),
        }
    });
    let mut turns = 0;
    let heard = poll_fn(|cx| {
        turns += 1;
        if turns > MOST_TURNS {
            return Poll::Ready(Err("the node never rests".into()));
        }
        going_on.as_mut().poll(cx)
    });
    assert_eq!(heard.await?, []);
    assert_eq!(host.count(), (3, 3));
    Ok(())
}

/// The beacons of all interfaces share the group port. A socket that was ended says so to
/// whoever reads it, and one that was not has nothing to read.
#[test]
fn sockets_on_one_port_are_all_ended() -> TestResult {
    let port = free_port()?;
    let sockets = (0..20)
        .map(|_| {
            let socket = Socket::new(Domain::IPV6, Type::DGRAM, None)?;
            socket.set_reuse_port(true)?;
            socket.set_nonblocking(true)?;
            socket.bind(&SocketAddr::from((Ipv6Addr::UNSPECIFIED, port)).into())?;
            Ok(UdpSocket::from(socket))
        })
        .collect::<TestResult<Vec<_>>>()?;
    for (which, socket) in sockets.iter().enumerate() {
        if ThisHost.end(socket) == Closes::SoonAfter {
            let read = socket.recv(&mut [0; 9]);
            assert!(matches!(read, Ok(0)), "{which}: {read:?}");
        }
    }
    Ok(())
}

/// On the sockets of this system.
#[tokio::test]
async fn a_socket_that_was_ended_hears_nothing_and_leaves_its_port_when_it_is_closed() -> TestResult
{
    let ip: IpAddr = "127.0.0.1".parse()?;
    let socket = UdpSocket::bind((ip, 0))?;
    socket.set_read_timeout(Some(Duration::from_millis(100)))?;
    let at = socket.local_addr()?;
    let peer = UdpSocket::bind((ip, 0))?;
    if ThisHost.end(&socket) == Closes::SoonAfter {
        peer.send_to(b"late", at)?;
        let heard = socket.recv(&mut [0; 9]);
        assert!(!matches!(heard, Ok(1..)), "{heard:?}");
    }
    ThisHost.close(socket);
    UdpSocket::bind(at)?;
    Ok(())
}

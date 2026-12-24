use std::collections::BTreeMap;
use std::fmt;
use std::io::{self, IoSliceMut};
use std::net::{IpAddr, Ipv4Addr, Ipv6Addr, Shutdown, SocketAddr, UdpSocket};
use std::os::fd::AsFd;
use std::pin::Pin;
use std::sync::atomic::{AtomicBool, Ordering};
use std::sync::{Arc, Mutex, MutexGuard, PoisonError};
use std::task::{Context, Poll};
use std::time::Duration;

use quinn::udp::{RecvMeta, Transmit};
use quinn::{AsyncUdpSocket, Endpoint, UdpPoller};
use socket2::SockRef;
use tokio::sync::Notify;
use tokio::time::{Interval, MissedTickBehavior, interval, timeout};

use crate::endpoints::Host;

const LETS_GO_WITHIN: Duration = Duration::from_millis(50);
const TELLS_ITS_PEERS_WITHIN: Duration = Duration::from_millis(50);
const SOCKETS_QUINN_KEEPS: usize = 2;
const MOST_ENDED_ON_ONE_PORT: u16 = 1_024;

#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum Closes {
    AtOnce,
    SoonAfter,
}

pub(crate) fn end(socket: &UdpSocket) -> Closes {
    if cfg!(target_vendor = "apple") {
        drop(end_its_flows(socket));
        Closes::SoonAfter
    } else {
        Closes::AtOnce
    }
}

fn end_its_flows(socket: &UdpSocket) -> io::Result<()> {
    let ending = SockRef::from(socket);
    let nobody: IpAddr = if socket.local_addr()?.is_ipv6() {
        ending.bind_device_by_index_v6(None)?;
        Ipv6Addr::LOCALHOST.into()
    } else {
        ending.bind_device_by_index_v4(None)?;
        Ipv4Addr::LOCALHOST.into()
    };
    connect_apart_from_others_on_the_port(socket, nobody)?;
    ending.shutdown(Shutdown::Both)
}

fn connect_apart_from_others_on_the_port(socket: &UdpSocket, to: IpAddr) -> io::Result<()> {
    let mut connected = Err(io::ErrorKind::AddrInUse.into());
    for port in 1..=MOST_ENDED_ON_ONE_PORT {
        connected = socket.connect((to, port));
        let taken = |error: &io::Error| error.kind() == io::ErrorKind::AddrInUse;
        if !connected.as_ref().is_err_and(taken) {
            break;
        }
    }
    connected
}

#[derive(Debug, Clone, Copy, PartialEq, Eq)]
enum Stage {
    Open,
    Ended,
    LettingGo,
}

struct Tracked {
    socket: UdpSocket,
    stage: Stage,
    is_ended: Arc<AtomicBool>,
}

#[derive(Default)]
struct State {
    next: u64,
    sockets: BTreeMap<u64, Tracked>,
}

pub(crate) struct Closing {
    host: Arc<dyn Host>,
    state: Mutex<State>,
    ended: Notify,
    pace: tokio::sync::Mutex<Option<Interval>>,
}

impl Closing {
    pub(crate) fn on(host: Arc<dyn Host>) -> Arc<Self> {
        Arc::new(Self {
            host,
            state: Mutex::new(State::default()),
            ended: Notify::new(),
            pace: tokio::sync::Mutex::new(None),
        })
    }

    fn state(&self) -> MutexGuard<'_, State> {
        self.state.lock().unwrap_or_else(PoisonError::into_inner)
    }

    pub(crate) fn outlive(self: &Arc<Self>, socket: &impl AsFd) -> io::Result<Outlived> {
        let last = socket.as_fd().try_clone_to_owned()?.into();
        let mut state = self.state();
        let key = state.next;
        state.next += 1;
        let is_ended = Arc::new(AtomicBool::new(false));
        let tracked = Tracked {
            socket: last,
            stage: Stage::Open,
            is_ended: Arc::clone(&is_ended),
        };
        state.sockets.insert(key, tracked);
        Ok(Outlived {
            key,
            is_ended,
            closing: Arc::clone(self),
        })
    }

    fn end(&self, key: u64) {
        let mut state = self.state();
        let Some(tracked) = state.sockets.get_mut(&key) else {
            return;
        };
        if tracked.stage != Stage::Open {
            return;
        }
        tracked.is_ended.store(true, Ordering::Relaxed);
        match self.host.end(&tracked.socket) {
            Closes::SoonAfter => {
                tracked.stage = Stage::Ended;
                self.ended.notify_one();
            }
            Closes::AtOnce => {
                if let Some(tracked) = state.sockets.remove(&key) {
                    self.host.close(tracked.socket);
                }
            }
        }
    }

    fn end_all(&self) {
        let keys: Vec<u64> = self.state().sockets.keys().copied().collect();
        for key in keys {
            self.end(key);
        }
    }

    fn is_ending(&self) -> bool {
        let state = self.state();
        state
            .sockets
            .values()
            .any(|tracked| tracked.stage != Stage::Open)
    }

    fn let_go(&self) {
        let mut state = self.state();
        let gone: Vec<_> = state
            .sockets
            .extract_if(.., |_, tracked| tracked.stage == Stage::LettingGo)
            .collect();
        for tracked in state.sockets.values_mut() {
            if tracked.stage == Stage::Ended {
                tracked.stage = Stage::LettingGo;
            }
        }
        drop(state);
        for (_, tracked) in gone {
            self.host.close(tracked.socket);
        }
    }

    pub(crate) async fn close_what_ended(&self) {
        let mut pace = self.pace.lock().await;
        let pace = pace.get_or_insert_with(pace_of_letting_go);
        while self.is_ending() {
            pace.tick().await;
            self.let_go();
        }
        self.ended.notified().await;
    }
}

fn pace_of_letting_go() -> Interval {
    let mut pace = interval(LETS_GO_WITHIN);
    pace.set_missed_tick_behavior(MissedTickBehavior::Delay);
    pace
}

pub(crate) struct Outlived {
    key: u64,
    is_ended: Arc<AtomicBool>,
    closing: Arc<Closing>,
}

impl Outlived {
    pub(crate) fn is_ended(&self) -> bool {
        self.is_ended.load(Ordering::Relaxed)
    }
}

impl Drop for Outlived {
    fn drop(&mut self) {
        self.closing.end(self.key);
    }
}

pub struct Sockets(Arc<Closing>);

impl fmt::Debug for Sockets {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        f.write_str("Sockets")
    }
}

impl Sockets {
    pub(crate) fn new(closing: &Arc<Closing>) -> Self {
        Self(Arc::clone(closing))
    }

    pub async fn close(self) {
        let mut pace = pace_of_letting_go();
        pace.tick().await;
        pace.tick().await;
        self.0.end_all();
        while self.0.is_ending() {
            pace.tick().await;
            self.0.let_go();
        }
    }
}

pub(crate) struct QuicSocket {
    socket: Arc<dyn AsyncUdpSocket>,
    outlived: Outlived,
}

impl QuicSocket {
    pub(crate) fn new(socket: Arc<dyn AsyncUdpSocket>, outlived: Outlived) -> Self {
        Self { socket, outlived }
    }
}

impl fmt::Debug for QuicSocket {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        self.socket.fmt(f)
    }
}

impl AsyncUdpSocket for QuicSocket {
    fn create_io_poller(self: Arc<Self>) -> Pin<Box<dyn UdpPoller>> {
        Arc::clone(&self.socket).create_io_poller()
    }

    fn try_send(&self, transmit: &Transmit<'_>) -> io::Result<()> {
        if self.outlived.is_ended() {
            return Ok(());
        }
        self.socket.try_send(transmit)
    }

    fn poll_recv(
        &self,
        cx: &mut Context<'_>,
        bufs: &mut [IoSliceMut<'_>],
        meta: &mut [RecvMeta],
    ) -> Poll<io::Result<usize>> {
        if self.outlived.is_ended() {
            return Poll::Pending;
        }
        self.socket.poll_recv(cx, bufs, meta)
    }

    fn local_addr(&self) -> io::Result<SocketAddr> {
        self.socket.local_addr()
    }

    fn max_transmit_segments(&self) -> usize {
        self.socket.max_transmit_segments()
    }

    fn max_receive_segments(&self) -> usize {
        self.socket.max_receive_segments()
    }

    fn may_fragment(&self) -> bool {
        self.socket.may_fragment()
    }
}

#[derive(Debug)]
struct Nowhere;

impl UdpPoller for Nowhere {
    fn poll_writable(self: Pin<&mut Self>, _cx: &mut Context<'_>) -> Poll<io::Result<()>> {
        Poll::Ready(Ok(()))
    }
}

impl AsyncUdpSocket for Nowhere {
    fn create_io_poller(self: Arc<Self>) -> Pin<Box<dyn UdpPoller>> {
        Box::pin(Self)
    }

    fn try_send(&self, _transmit: &Transmit<'_>) -> io::Result<()> {
        Ok(())
    }

    fn poll_recv(
        &self,
        _cx: &mut Context<'_>,
        _bufs: &mut [IoSliceMut<'_>],
        _meta: &mut [RecvMeta],
    ) -> Poll<io::Result<usize>> {
        Poll::Pending
    }

    fn local_addr(&self) -> io::Result<SocketAddr> {
        Ok((Ipv6Addr::UNSPECIFIED, 0).into())
    }
}

pub(crate) async fn leave_socket(closed: Endpoint) {
    drop(timeout(TELLS_ITS_PEERS_WITHIN, closed.wait_idle()).await);
    for _ in 0..SOCKETS_QUINN_KEEPS {
        drop(closed.rebind_abstract(Arc::new(Nowhere)));
    }
}

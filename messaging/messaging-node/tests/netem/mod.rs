//! A path shaped as netem shapes it on a veth. [`WIRE_OVERHEAD`] is what netem charges
//! a datagram besides its payload. A [`Relay`] carries one QUIC link on 127.0.0.1
//! across a pair of in-memory radios and counts each datagram that many bytes longer.

use std::error::Error;
use std::io;
use std::net::SocketAddr;
use std::sync::{Mutex, MutexGuard, PoisonError};

use messaging_link::{LaneSender, LinkReceiver, RawTransport};
use messaging_link_memory::{Air, Shape};
use tokio::net::UdpSocket;

/// The bytes netem counts on a veth for a datagram besides its payload: Ethernet 14,
/// IPv6 40, UDP 8.
pub const WIRE_OVERHEAD: usize = 62;

/// The two sockets of the relay of one link: the dialer sends to `front`, and `back`
/// talks to the acceptor.
#[derive(Debug)]
pub struct Relay {
    front: UdpSocket,
    back: UdpSocket,
}

impl Relay {
    pub async fn bind() -> io::Result<Self> {
        Ok(Self {
            front: UdpSocket::bind("127.0.0.1:0").await?,
            back: UdpSocket::bind("127.0.0.1:0").await?,
        })
    }

    /// The address the dialer dials.
    pub fn addr(&self) -> io::Result<SocketAddr> {
        self.front.local_addr()
    }

    /// Carries the link from the dialer, on radio `near`, to the acceptor at
    /// `acceptor`, on radio `far`, both ways shaped by `shape`, until it fails. Hands
    /// `note` the radio that sent each datagram and its length as the relay takes it.
    pub async fn carry(
        &self,
        air: &Air,
        (near, far): (usize, usize),
        shape: Shape,
        acceptor: SocketAddr,
        note: impl Fn(usize, usize),
    ) -> Result<(), Box<dyn Error>> {
        air.set_shape(near, far, shape);
        air.set_shape(far, near, shape);
        let (at_near, _) = air.radio(near);
        let (at_far, _) = air.radio(far);
        let ((mut up, _), (_, mut up_out)) =
            tokio::try_join!(at_near.connect(&far), at_far.accept())?;
        let ((mut down, _), (_, mut down_out)) =
            tokio::try_join!(at_far.connect(&near), at_near.accept())?;
        let dialer = Mutex::new(None);
        let acceptor = Mutex::new(Some(acceptor));
        let heard = Mutex::new(None);
        tokio::try_join!(
            onto_air(&self.front, &mut up, &dialer, |len| note(near, len)),
            off_air(&self.back, &mut up_out, &acceptor),
            onto_air(&self.back, &mut down, &heard, |len| note(far, len)),
            off_air(&self.front, &mut down_out, &dialer),
        )?;
        Ok(())
    }
}

fn shared<T>(value: &Mutex<T>) -> MutexGuard<'_, T> {
    value.lock().unwrap_or_else(PoisonError::into_inner)
}

/// Takes each datagram `socket` receives onto the air, handing `note` its length.
async fn onto_air(
    socket: &UdpSocket,
    to: &mut impl LaneSender,
    sender_addr: &Mutex<Option<SocketAddr>>,
    note: impl Fn(usize),
) -> Result<(), Box<dyn Error>> {
    let mut buffer = vec![0u8; 65_536];
    loop {
        let (len, addr) = socket.recv_from(&mut buffer).await?;
        *shared(sender_addr) = Some(addr);
        note(len);
        let mut message = buffer.get(..len).ok_or("datagram too long")?.to_vec();
        message.resize(len + WIRE_OVERHEAD, 0);
        to.send(message).await?;
    }
}

/// Hands each message off the air to the address `to` holds, from `socket`.
async fn off_air(
    socket: &UdpSocket,
    from: &mut impl LinkReceiver,
    to: &Mutex<Option<SocketAddr>>,
) -> Result<(), Box<dyn Error>> {
    loop {
        let mut message = from.recv().await?;
        message.truncate(message.len().saturating_sub(WIRE_OVERHEAD));
        let addr = shared(to).ok_or("no address to hand a datagram to")?;
        socket.send_to(&message, addr).await?;
    }
}

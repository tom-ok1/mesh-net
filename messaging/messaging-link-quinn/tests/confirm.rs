//! A dialer has its link only once it has read the acceptor's preamble. A raw quinn
//! endpoint with the TLS of a trusted node accepts the dial, opens the stream and
//! holds its preamble until told; the dialer has no link before it, and the link
//! carries a message each way after it.

use std::sync::Arc;
use std::time::Duration;

use messaging_identity::Membership;
use messaging_link::{
    Lane, LaneSender, LinkErrorKind, LinkReceiver, LinkSender, NodeId, PeerKey, Transport,
};
use messaging_link_quinn::QuinnTransport;
use messaging_link_tls::{TlsConfigs, tls_configs};
use messaging_testkit::members;
use tokio::sync::oneshot;
use tokio::time::timeout;

type TestResult<T = ()> = Result<T, Box<dyn std::error::Error>>;

const ALPN: &[u8] = b"mesh/4";
const PREAMBLE: u8 = 0x6d;
const STALL: Duration = Duration::from_millis(500);
const PATIENCE: Duration = Duration::from_secs(3);

fn trusted() -> TestResult<Membership> {
    members(&[1, 2])
}

fn raw_acceptor(seed: u8) -> TestResult<quinn::Endpoint> {
    let TlsConfigs { server, .. } = tls_configs([seed; 32], &trusted()?, ALPN)?;
    let server = quinn::ServerConfig::with_crypto(Arc::new(
        quinn::crypto::rustls::QuicServerConfig::try_from(server)?,
    ));
    Ok(quinn::Endpoint::server(server, "127.0.0.1:0".parse()?)?)
}

/// What the raw acceptor holds once it sent its preamble: the connection and both
/// halves of the stream.
type Accepted = (quinn::Connection, quinn::SendStream, quinn::RecvStream);

/// Accepts one dial at `acceptor`, opens the stream, waits for `go`, then writes
/// `preamble`.
async fn accept_and_open(
    acceptor: &quinn::Endpoint,
    go: oneshot::Receiver<()>,
    preamble: u8,
) -> TestResult<Accepted> {
    let connection = acceptor.accept().await.ok_or("no dial")?.await?;
    let (mut send, recv) = connection.open_bi().await?;
    go.await?;
    send.write_all(&[preamble]).await?;
    Ok((connection, send, recv))
}

#[tokio::test]
async fn the_dialer_has_its_link_only_once_it_read_the_acceptors_preamble() -> TestResult {
    let dialer = QuinnTransport::bind("127.0.0.1:0".parse()?, [1; 32], &trusted()?)?;
    let acceptor = raw_acceptor(2)?;
    let to = acceptor.local_addr()?;
    let (go, gone) = oneshot::channel();
    let dialing = async {
        let connect = async { dialer.connect(&to.into()).await };
        tokio::pin!(connect);
        let before = timeout(STALL, &mut connect).await;
        assert!(
            before.is_err(),
            "the dialer had a link before the acceptor's preamble"
        );
        let _ = go.send(());
        Ok::<_, Box<dyn std::error::Error>>(timeout(PATIENCE, &mut connect).await??)
    };
    let (linked, held) = tokio::join!(dialing, accept_and_open(&acceptor, gone, PREAMBLE));
    let mut link = linked?;
    let (_connection, mut send, mut recv) = held?;

    link.sender
        .lane(Lane::new(0).unwrap())
        .send(b"ping".to_vec())
        .await?;
    let mut framed = [0u8; 8];
    recv.read_exact(&mut framed).await?;
    assert_eq!(framed, [0, 0, 0, 4, b'p', b'i', b'n', b'g']);
    send.write_all(&[0, 0, 0, 4, b'p', b'o', b'n', b'g'])
        .await?;
    assert_eq!(link.receiver.recv().await?, b"pong");
    Ok(())
}

/// An acceptor that already has a link to the dialer closes the new one at once, before
/// the dialer has it. TLS has shown by then who the acceptor is, and the failed dial says
/// so. That of a stranger is still refused as untrusted.
#[tokio::test]
async fn a_dial_the_acceptor_closes_says_whom_it_reached() -> TestResult {
    let dialer = QuinnTransport::bind("127.0.0.1:0".parse()?, [1; 32], &trusted()?)?;
    let acceptor = raw_acceptor(2)?;
    let to = acceptor.local_addr()?;
    let closing = async {
        let connection = acceptor.accept().await.ok_or("no dial")?.await?;
        connection.close(1u32.into(), b"has one");
        Ok::<_, Box<dyn std::error::Error>>(())
    };
    let (outcome, closed) = tokio::join!(
        timeout(PATIENCE, async { dialer.connect(&to.into()).await }),
        closing
    );
    closed?;
    let failed = outcome?.err().ok_or("the dialer took a closed link")?;
    assert_eq!(failed.kind(), LinkErrorKind::Transport);
    let peer = trusted()?.key_of(NodeId::from_raw(2)).ok_or("no key")?;
    assert_eq!(failed.reached(), Some(PeerKey::from_bytes(peer)));

    let stranger = QuinnTransport::bind("127.0.0.1:0".parse()?, [3; 32], &members(&[2, 3])?)?;
    let (outcome, ()) = tokio::join!(
        timeout(PATIENCE, async { stranger.connect(&to.into()).await }),
        async {
            if let Some(dial) = acceptor.accept().await {
                drop(dial.await);
            }
        }
    );
    let refused = outcome?.err().ok_or("a stranger was taken")?;
    assert_eq!(refused.kind(), LinkErrorKind::Untrusted);
    Ok(())
}

#[tokio::test]
async fn a_dialer_refuses_a_link_whose_preamble_is_another_byte() -> TestResult {
    let dialer = QuinnTransport::bind("127.0.0.1:0".parse()?, [1; 32], &trusted()?)?;
    let acceptor = raw_acceptor(2)?;
    let to = acceptor.local_addr()?;
    let (go, gone) = oneshot::channel();
    let _ = go.send(());
    let (outcome, held) = tokio::join!(
        timeout(PATIENCE, async { dialer.connect(&to.into()).await }),
        accept_and_open(&acceptor, gone, 0x00)
    );
    held?;
    let refused = outcome?
        .err()
        .ok_or("the dialer took a link with a wrong preamble")?;
    assert_eq!(refused.kind(), LinkErrorKind::Transport);
    Ok(())
}

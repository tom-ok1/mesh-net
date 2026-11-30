//! A dialer has its link only once the acceptor confirmed it. A raw quinn endpoint
//! with the TLS of a trusted node accepts the dial and reads the preamble, then
//! holds its confirmation until told; the dialer has no link before it, and the
//! link carries a message each way after it.

use std::sync::Arc;
use std::time::Duration;

use messaging_identity::{NodeKey, TrustedKeys};
use messaging_link::{LinkErrorKind, LinkReceiver, LinkSender, Transport};
use messaging_link_quinn::QuinnTransport;
use messaging_link_tls::{TlsConfigs, tls_configs};
use tokio::sync::oneshot;
use tokio::time::timeout;

type TestResult<T = ()> = Result<T, Box<dyn std::error::Error>>;

const ALPN: &[u8] = b"mesh/2";
const PREAMBLE: u8 = 0x6d;
const CONFIRMATION: u8 = 0x6d;
const STALL: Duration = Duration::from_millis(500);
const PATIENCE: Duration = Duration::from_secs(3);

fn trusted() -> TestResult<TrustedKeys> {
    Ok(TrustedKeys::new(
        [1u8, 2].map(|s| NodeKey::from_seed([s; 32]).node_id()),
    )?)
}

fn raw_acceptor(seed: u8) -> TestResult<quinn::Endpoint> {
    let TlsConfigs { server, .. } = tls_configs([seed; 32], &trusted()?, ALPN)?;
    let server = quinn::ServerConfig::with_crypto(Arc::new(
        quinn::crypto::rustls::QuicServerConfig::try_from(server)?,
    ));
    Ok(quinn::Endpoint::server(server, "127.0.0.1:0".parse()?)?)
}

/// What the raw acceptor holds once it confirmed: the connection and both halves
/// of the stream.
type Accepted = (quinn::Connection, quinn::SendStream, quinn::RecvStream);

/// Accepts one dial at `acceptor`, reads and checks the preamble, waits for
/// `confirm`, then writes `confirmation`.
async fn accept_and_confirm(
    acceptor: &quinn::Endpoint,
    confirm: oneshot::Receiver<()>,
    confirmation: u8,
) -> TestResult<Accepted> {
    let connection = acceptor.accept().await.ok_or("no dial")?.await?;
    let (mut send, mut recv) = connection.accept_bi().await?;
    let mut preamble = [0u8; 1];
    recv.read_exact(&mut preamble).await?;
    assert_eq!(preamble, [PREAMBLE]);
    confirm.await?;
    send.write_all(&[confirmation]).await?;
    Ok((connection, send, recv))
}

#[tokio::test]
async fn the_dialer_has_its_link_only_once_the_acceptor_confirmed_it() -> TestResult {
    let dialer = QuinnTransport::bind("127.0.0.1:0".parse()?, [1; 32], &trusted()?)?;
    let acceptor = raw_acceptor(2)?;
    let to = acceptor.local_addr()?;
    let (confirm, confirmed) = oneshot::channel();
    let dialing = async {
        let connect = dialer.connect(&to);
        tokio::pin!(connect);
        let before = timeout(STALL, &mut connect).await;
        assert!(
            before.is_err(),
            "the dialer had a link before it was confirmed"
        );
        let _ = confirm.send(());
        Ok::<_, Box<dyn std::error::Error>>(timeout(PATIENCE, &mut connect).await??)
    };
    let (linked, held) = tokio::join!(
        dialing,
        accept_and_confirm(&acceptor, confirmed, CONFIRMATION)
    );
    let mut link = linked?;
    let (_connection, mut send, mut recv) = held?;

    link.sender.send(b"ping".to_vec()).await?;
    let mut framed = [0u8; 8];
    recv.read_exact(&mut framed).await?;
    assert_eq!(framed, [0, 0, 0, 4, b'p', b'i', b'n', b'g']);
    send.write_all(&[0, 0, 0, 4, b'p', b'o', b'n', b'g'])
        .await?;
    assert_eq!(link.receiver.recv().await?, b"pong");
    Ok(())
}

#[tokio::test]
async fn a_dialer_refuses_a_link_whose_confirmation_is_another_byte() -> TestResult {
    let dialer = QuinnTransport::bind("127.0.0.1:0".parse()?, [1; 32], &trusted()?)?;
    let acceptor = raw_acceptor(2)?;
    let to = acceptor.local_addr()?;
    let (confirm, confirmed) = oneshot::channel();
    let _ = confirm.send(());
    let (outcome, held) = tokio::join!(
        timeout(PATIENCE, dialer.connect(&to)),
        accept_and_confirm(&acceptor, confirmed, 0x00)
    );
    held?;
    let refused = outcome?
        .err()
        .ok_or("the dialer took a link with a wrong confirmation")?;
    assert_eq!(refused.kind(), LinkErrorKind::Transport);
    Ok(())
}

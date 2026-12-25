use std::sync::Arc;

use messaging_identity::Membership;
use messaging_link::{Beacon, LinkError, LinkErrorKind, PeerKey, Transport};
use messaging_proto::{AttachmentId, DialFailure, DialTarget, LinkKind};
use tokio::sync::mpsc;
use tokio::task::yield_now;
use tracing::field::{Empty, display};
use tracing::{Instrument, Span, debug, info_span, warn};

use super::log::{Reason, source};
use super::{DialEnd, Input};
use crate::TARGET;
use crate::sys::Clock;

const BEACON_PAUSE_MS: u64 = 100;

pub(super) type AnnounceBatch = Vec<(AttachmentId, Vec<u8>)>;

pub(super) async fn accept_loop<T: Transport>(
    transport: Arc<T>,
    events: mpsc::Sender<Input<T::Sender, T::Receiver>>,
) {
    loop {
        match transport.accept().await {
            Ok(link) => {
                if events
                    .send(Input::Up {
                        link,
                        kind: LinkKind::Accepted,
                    })
                    .await
                    .is_err()
                {
                    return;
                }
            }
            Err(error) if error.kind() == LinkErrorKind::Closed => return,
            Err(error) => {
                warn!(
                    target: TARGET,
                    reason = Reason::Link(error.kind()).as_str(),
                    %error,
                    "accept failed"
                );
                yield_now().await;
            }
        }
    }
}

pub(super) async fn knock_loop<T: Transport>(
    transport: Arc<T>,
    events: mpsc::Sender<Input<T::Sender, T::Receiver>>,
) {
    loop {
        let on = transport.knocked().await;
        if events.send(Input::Knocked(on)).await.is_err() {
            return;
        }
    }
}

pub(super) fn dial_span(target: DialTarget) -> Span {
    let kind = LinkKind::Dialed(target);
    match target {
        DialTarget::Peer(peer) => {
            info_span!(
                target: TARGET,
                "dial",
                peer = %peer.peer,
                attachment = peer.attachment.as_raw(),
                source = source(kind)
            )
        }
        DialTarget::Static { attachment, .. } => {
            info_span!(
                target: TARGET,
                "dial",
                peer = Empty,
                attachment = attachment.as_raw(),
                source = source(kind)
            )
        }
    }
}

pub(super) fn say_dial_failed(dial: &Span, reason: Reason, error: Option<&str>, again: bool) {
    let (reason, error) = (reason.as_str(), error.map(display));
    if again {
        debug!(target: TARGET, parent: dial, reason, error, "dial failed");
    } else {
        warn!(target: TARGET, parent: dial, reason, error, "dial failed");
    }
}

pub(super) async fn dial_target<T: Transport>(
    transport: Arc<T>,
    target: DialTarget,
    addr: T::Addr,
    members: Membership,
    events: mpsc::Sender<Input<T::Sender, T::Receiver>>,
) {
    let dial = dial_span(target);
    let connecting = async {
        match target {
            DialTarget::Static { .. } => transport.connect(&addr).await,
            DialTarget::Peer(peer) => {
                let key = members
                    .key_of(peer.peer)
                    .map(PeerKey::from_bytes)
                    .ok_or_else(|| LinkError::new(LinkErrorKind::Untrusted))?;
                transport.connect_to(&addr, &key).await
            }
        }
    };
    let connected = connecting.instrument(dial.clone()).await;
    let reached = match &connected {
        Ok(link) => Some(link.peer),
        Err(error) => error.reached(),
    };
    if let (DialTarget::Static { .. }, Some(reached)) = (
        target,
        reached.and_then(|key| members.node_of(key.as_bytes())),
    ) {
        dial.record("peer", display(reached));
    }
    let input = match connected {
        Ok(link) => {
            drop(dial);
            Input::Up {
                link,
                kind: LinkKind::Dialed(target),
            }
        }
        Err(error) => {
            let ended = match (error.kind(), reached) {
                (LinkErrorKind::Untrusted, _) => DialEnd::Failed(DialFailure::Untrusted),
                (_, Some(by)) => DialEnd::Closed(by),
                (_, None) => DialEnd::Failed(DialFailure::Unreachable),
            };
            Input::DialEnded {
                target,
                ended,
                dial,
                reason: error.kind(),
                error: error.to_string(),
            }
        }
    };
    drop(events.send(input).await);
}

pub(super) async fn beacon_send_loop<B: Beacon>(
    beacon: Arc<B>,
    mut queue: mpsc::Receiver<AnnounceBatch>,
) {
    while let Some(batch) = queue.recv().await {
        for (attachment, datagram) in batch {
            if let Err(error) = beacon.send(attachment, datagram).await {
                warn!(
                    target: TARGET,
                    attachment = attachment.as_raw(),
                    reason = Reason::Link(error.kind()).as_str(),
                    %error,
                    "beacon send failed"
                );
            }
        }
    }
}

pub(super) async fn beacon_rescan_loop<B: Beacon>(beacon: Arc<B>, clock: Clock, every_ms: u64) {
    loop {
        if let Err(error) = beacon.rescan().await {
            warn!(
                target: TARGET,
                reason = Reason::Link(error.kind()).as_str(),
                %error,
                "beacon rescan failed"
            );
        }
        clock.sleep_for(every_ms.max(1)).await;
    }
}

pub(super) async fn beacon_recv_loop<B: Beacon, S, R>(
    beacon: Arc<B>,
    clock: Clock,
    events: mpsc::Sender<Input<S, R>>,
) {
    loop {
        match beacon.recv().await {
            Ok(event) => {
                if events.send(Input::Beacon(event)).await.is_err() {
                    return;
                }
            }
            Err(error) if error.kind() == LinkErrorKind::Closed => return,
            Err(error) => {
                warn!(
                    target: TARGET,
                    reason = Reason::Link(error.kind()).as_str(),
                    %error,
                    "beacon receive failed"
                );
                clock.sleep_for(BEACON_PAUSE_MS).await;
            }
        }
    }
}

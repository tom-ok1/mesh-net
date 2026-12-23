use std::collections::BTreeMap;

use messaging_link::{Beacon, LaneSender, Link, LinkError, LinkReceiver, LinkSender, Transport};
use messaging_proto::{LANES, LaneIndex, LinkId, LinkKind, Sending};
use messaging_wire::NodeId;
use tokio::sync::mpsc;
use tokio::task::AbortHandle;
use tracing::field::{Empty, display};
use tracing::{Span, info, info_span, warn};

use super::log::{Reason, source};
use super::{Input, LinkRuntime, link_lane};
use crate::TARGET;

pub(super) struct Attached<S> {
    pub(super) sender: S,
    pub(super) lanes: BTreeMap<LaneIndex, Outbox>,
    reader: AbortHandle,
    pub(super) span: Span,
}

pub(super) struct Outbox {
    pub(super) frames: mpsc::Sender<(Sending, Vec<u8>)>,
    writer: AbortHandle,
}

impl<T: Transport, B: Beacon<Addr = T::Addr>> LinkRuntime<T, B> {
    pub(super) fn attach(
        &mut self,
        id: LinkId,
        peer: NodeId,
        link: Link<T::Sender, T::Receiver>,
        kind: LinkKind,
    ) {
        let span = info_span!(
            target: TARGET,
            parent: &self.span,
            "link",
            peer = %peer,
            link = id.as_raw(),
            source = source(kind),
            attachment = link.attachment.as_raw(),
            reason = Empty,
        );
        info!(target: TARGET, parent: &span, "link up");
        let reader = self
            .tasks
            .spawn(read_loop(id, link.receiver, self.events.clone()));
        let lanes = LANES
            .into_iter()
            .filter_map(|lane| Some((lane, link_lane(lane)?)))
            .map(|(lane, on_link)| {
                let (frames, queue) = mpsc::channel(1);
                let writer = self.tasks.spawn(write_loop(
                    id,
                    link.sender.lane(on_link),
                    queue,
                    self.events.clone(),
                ));
                let outbox = Outbox { frames, writer };
                (lane, outbox)
            })
            .collect();
        self.links.insert(
            id,
            Attached {
                sender: link.sender,
                lanes,
                reader,
                span,
            },
        );
    }

    pub(super) fn link_span(&self, link: LinkId) -> Span {
        self.links
            .get(&link)
            .map(|attached| attached.span.clone())
            .or_else(|| self.ending.get(&link).cloned())
            .unwrap_or_else(Span::current)
    }

    pub(super) fn link_failed(&mut self, link: LinkId, reason: Reason, error: Option<&LinkError>) {
        if self.detach(link, reason, error) {
            self.core.link_down(self.clock.now(), link);
        }
    }

    pub(super) fn detach(
        &mut self,
        link: LinkId,
        reason: Reason,
        error: Option<&LinkError>,
    ) -> bool {
        let Some(attached) = self.links.remove(&link) else {
            return false;
        };
        attached.reader.abort();
        for outbox in attached.lanes.values() {
            outbox.writer.abort();
        }
        let error = error.map(display);
        attached.span.record("reason", reason.as_str());
        if reason == Reason::FullQueue {
            warn!(
                target: TARGET,
                parent: &attached.span,
                reason = reason.as_str(),
                error,
                "link down"
            );
        } else {
            info!(
                target: TARGET,
                parent: &attached.span,
                reason = reason.as_str(),
                error,
                "link down"
            );
        }
        self.ending.insert(link, attached.span.clone());
        true
    }
}

async fn read_loop<S, R: LinkReceiver>(
    link: LinkId,
    mut receiver: R,
    events: mpsc::Sender<Input<S, R>>,
) {
    let error = loop {
        match receiver.recv().await {
            Ok(bytes) => {
                if events.send(Input::Received { link, bytes }).await.is_err() {
                    return;
                }
            }
            Err(error) => break error,
        }
    };
    drop(events.send(Input::Down { link, error }).await);
}

async fn write_loop<L: LaneSender, S, R>(
    link: LinkId,
    mut sender: L,
    mut queue: mpsc::Receiver<(Sending, Vec<u8>)>,
    events: mpsc::Sender<Input<S, R>>,
) {
    while let Some((sending, message)) = queue.recv().await {
        if let Err(error) = sender.send(message).await {
            drop(events.send(Input::Down { link, error }).await);
            return;
        }
        if events.send(Input::Sent { sending }).await.is_err() {
            return;
        }
    }
}

use std::{fmt, time::Duration};
use tokio::sync::oneshot;

enum Dispatch {
    Send(Vec<u8>, oneshot::Sender<Result<(), model::ReplyError>>),
    Submit(Vec<u8>),
    Abandon,
}
struct Pending {
    handle: model::ReplyHandle,
    on_drop: Vec<u8>,
    dispatch: Box<dyn FnOnce(Response) + Send + Sync>,
}
pub struct Responder {
    pending: Option<Pending>,
    clock: crate::sys::Clock,
    budget: Duration,
}
impl fmt::Debug for Responder {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        f.debug_struct("Responder").finish_non_exhaustive()
    }
}
impl Responder {
    #[must_use]
    pub fn remaining(&self) -> Duration {
        self.budget
            .saturating_sub(Duration::from_millis(self.clock.now().as_millis()))
    }
    pub async fn send(mut self, content: Vec<u8>) -> Result<(), model::ReplyError> {
        let (tx, rx) = oneshot::channel();
        self.dispatch(Dispatch::Send(content, tx));
        rx.await.map_err(|_| model::ReplyError::Unavailable)?
    }
    pub fn submit(mut self, content: Vec<u8>) {
        self.dispatch(Dispatch::Submit(content));
    }
    fn dispatch(&mut self, action: Dispatch) {
        if let Some(pending) = self.pending.take() {
            let (content, ack) = match action {
                Dispatch::Send(bytes, tx) => (bytes, Some(tx)),
                Dispatch::Submit(bytes) => (bytes, None),
                Dispatch::Abandon => (pending.on_drop, None),
            };
            (pending.dispatch)(Response {
                handle: pending.handle,
                content,
                ack,
            });
        }
    }
}
impl Drop for Responder {
    fn drop(&mut self) {
        self.dispatch(Dispatch::Abandon);
    }
}

#[derive(Debug)]
pub struct Request {
    pub source: model::NodeId,
    pub channel: Option<model::ChannelId>,
    pub payload: Vec<u8>,
    pub res: Responder,
}

#[derive(Debug)]
pub struct Response {
    handle: model::ReplyHandle,
    content: Vec<u8>,
    ack: Option<oneshot::Sender<Result<(), model::ReplyError>>>,
}

impl Response {
    pub fn commit(self, node: &mut dyn model::Messaging) -> Result<(), model::ReplyError> {
        let result = node.respond(self.handle, self.content);
        if let Some(ack) = self.ack {
            let _ = ack.send(result);
        }
        result
    }
}

impl Request {
    pub fn from_event(
        node: &dyn model::Messaging,
        event: model::IncomingEvent,
        on_drop: Vec<u8>,
        dispatch: impl FnOnce(Response) + Send + Sync + 'static,
    ) -> Option<Self> {
        let model::Event::Request {
            claimed,
            channel,
            token,
            payload,
            ..
        } = event
        else {
            return None;
        };
        let clock = crate::sys::Clock::start();
        let remaining = node.response_remaining(&token);
        let res = Responder {
            pending: Some(Pending {
                handle: token,
                on_drop,
                dispatch: Box::new(dispatch),
            }),
            clock,
            budget: remaining,
        };
        Some(Self {
            source: claimed,
            channel,
            payload,
            res,
        })
    }
}

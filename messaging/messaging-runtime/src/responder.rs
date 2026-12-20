use std::{fmt, time::Duration};
use tokio::sync::oneshot;

type Dispatch<T, E> =
    Box<dyn FnOnce(Option<T>, Option<oneshot::Sender<Result<(), E>>>) + Send + Sync>;

pub struct Responder<T = Vec<u8>, E = model::ReplyError> {
    dispatch: Option<Dispatch<T, E>>,
    remaining: Box<dyn Fn() -> Duration + Send + Sync>,
    stopped: fn() -> E,
}

impl<T, E> fmt::Debug for Responder<T, E> {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        f.debug_struct("Responder").finish_non_exhaustive()
    }
}

impl<T, E> Responder<T, E> {
    pub fn new(
        remaining: impl Fn() -> Duration + Send + Sync + 'static,
        stopped: fn() -> E,
        dispatch: impl FnOnce(Option<T>, Option<oneshot::Sender<Result<(), E>>>) + Send + Sync + 'static,
    ) -> Self {
        Self {
            dispatch: Some(Box::new(dispatch)),
            remaining: Box::new(remaining),
            stopped,
        }
    }

    #[must_use]
    pub fn remaining(&self) -> Duration {
        (self.remaining)()
    }

    pub async fn send(mut self, content: T) -> Result<(), E> {
        let (tx, rx) = oneshot::channel();
        if let Some(send) = self.dispatch.take() {
            send(Some(content), Some(tx));
        }
        rx.await.map_err(|_| (self.stopped)())?
    }

    pub fn submit(mut self, content: T) {
        if let Some(send) = self.dispatch.take() {
            send(Some(content), None);
        }
    }
}

impl<T, E> Drop for Responder<T, E> {
    fn drop(&mut self) {
        if let Some(send) = self.dispatch.take() {
            send(None, None);
        }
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
        let res = Responder::new(
            move || remaining.saturating_sub(Duration::from_millis(clock.now().as_millis())),
            || model::ReplyError::Unavailable,
            move |content, ack| {
                dispatch(Response {
                    handle: token,
                    content: content.unwrap_or(on_drop),
                    ack,
                });
            },
        );
        Some(Self {
            source: claimed,
            channel,
            payload,
            res,
        })
    }
}

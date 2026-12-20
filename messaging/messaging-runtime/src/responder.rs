use model::{Messaging, ReplyError, ReplyHandle};
use std::{
    sync::{Arc, Weak},
    time::Duration,
};
use tokio::sync::{mpsc, oneshot};

#[derive(Debug)]
pub struct ReplyLease {
    _owner: Arc<()>,
}

#[derive(Debug)]
pub struct ReplyScope {
    grants: model::ResponseScope,
    owner: Weak<()>,
}

impl ReplyScope {
    #[must_use]
    pub fn open() -> (Self, ReplyLease) {
        let owner = Arc::new(());
        (
            Self {
                grants: model::ResponseScope::default(),
                owner: Arc::downgrade(&owner),
            },
            ReplyLease { _owner: owner },
        )
    }

    pub fn close(self, node: &mut dyn Messaging, payload: Vec<u8>) -> Result<(), ReplyError> {
        node.close_reply_scope(&self.grants, payload)
    }
}

#[derive(Debug)]
pub struct Responses {
    tx: mpsc::UnboundedSender<Response>,
    rx: mpsc::UnboundedReceiver<Response>,
}

impl Default for Responses {
    fn default() -> Self {
        let (tx, rx) = mpsc::unbounded_channel();
        Self { tx, rx }
    }
}

impl Responses {
    pub async fn recv(&mut self) -> Option<Response> {
        self.rx.recv().await
    }

    pub fn request(
        &self,
        node: &dyn Messaging,
        event: model::IncomingEvent,
        on_drop: Vec<u8>,
    ) -> Option<Request> {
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
        Some(Request {
            source: claimed,
            channel,
            payload,
            res: self.responder(node, token, on_drop, None),
        })
    }

    pub fn scoped(
        &self,
        node: &dyn Messaging,
        mut handle: ReplyHandle,
        on_drop: Vec<u8>,
        scope: &ReplyScope,
    ) -> Result<Responder, ReplyError> {
        handle.attach(&scope.grants)?;
        Ok(self.responder(node, handle, on_drop, Some(scope.owner.clone())))
    }

    fn responder(
        &self,
        node: &dyn Messaging,
        handle: ReplyHandle,
        on_drop: Vec<u8>,
        owner: Option<Weak<()>>,
    ) -> Responder {
        let clock = crate::sys::Clock::start();
        let budget = node.response_remaining(&handle);
        Responder {
            clock,
            budget,
            tx: self.tx.clone(),
            pending: Some(Response {
                handle,
                owner,
                content: on_drop,
                ack: None,
            }),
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
pub struct Responder {
    pending: Option<Response>,
    tx: mpsc::UnboundedSender<Response>,
    clock: crate::sys::Clock,
    budget: Duration,
}

impl Responder {
    #[must_use]
    pub fn remaining(&self) -> Duration {
        self.budget
            .saturating_sub(Duration::from_millis(self.clock.now().as_millis()))
    }

    pub async fn send(mut self, content: Vec<u8>) -> Result<(), ReplyError> {
        let (tx, rx) = oneshot::channel();
        self.enqueue(content, Some(tx));
        rx.await.map_err(|_| ReplyError::Unavailable)?
    }

    pub fn submit(mut self, content: Vec<u8>) {
        self.enqueue(content, None);
    }

    fn enqueue(&mut self, content: Vec<u8>, ack: Option<oneshot::Sender<Result<(), ReplyError>>>) {
        if let Some(mut response) = self.pending.take() {
            response.content = content;
            response.ack = ack;
            let _ = self.tx.send(response);
        }
    }
}

impl Drop for Responder {
    fn drop(&mut self) {
        if let Some(response) = self.pending.take() {
            let _ = self.tx.send(response);
        }
    }
}

#[derive(Debug)]
pub struct Response {
    handle: ReplyHandle,
    owner: Option<Weak<()>>,
    content: Vec<u8>,
    ack: Option<oneshot::Sender<Result<(), ReplyError>>>,
}

impl Response {
    pub fn commit(self, node: &mut dyn Messaging) -> Result<(), ReplyError> {
        let result = if self.owner.is_some_and(|owner| owner.upgrade().is_none()) {
            Err(ReplyError::Unavailable)
        } else {
            node.respond(self.handle, self.content)
        };
        if let Some(ack) = self.ack {
            let _ = ack.send(result);
        }
        result
    }
}

use model::{Messaging, ReplyError, ReplyHandle, ResponseScope};
use std::time::Duration;
use tokio::sync::{mpsc, oneshot};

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

    pub fn scoped(
        &self,
        node: &mut dyn Messaging,
        handle: ReplyHandle,
        remaining: Duration,
        on_drop: Vec<u8>,
        scope: ResponseScope,
    ) -> Result<Responder, ReplyError> {
        node.assign_reply(&handle, scope)?;
        Ok(Responder {
            clock: crate::sys::Clock::start(),
            budget: remaining,
            tx: self.tx.clone(),
            pending: Some(Response {
                handle,
                content: on_drop,
                ack: None,
            }),
        })
    }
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
    content: Vec<u8>,
    ack: Option<oneshot::Sender<Result<(), ReplyError>>>,
}

impl Response {
    pub fn commit(self, node: &mut dyn Messaging) -> Result<(), ReplyError> {
        let result = node.respond(self.handle, self.content);
        if let Some(ack) = self.ack {
            let _ = ack.send(result);
        }
        result
    }
}

use super::{Class, Data, Delivery, Node, Payload, ResponseToken, Time};
use model::{ReplyError, ReplyHandle, ResponseScope};
use std::time::Duration;

impl Node {
    fn scope_mut(&mut self, token: ResponseToken) -> Option<&mut Option<ResponseScope>> {
        if token.claimed() != self.node_id() {
            return self.incoming.scope_mut(token);
        }
        match &mut self.requests.pending.get_mut(&token.request())?.delivery {
            Delivery::Local { scope, .. } => Some(scope),
            Delivery::Remote { .. } => None,
        }
    }

    pub(crate) fn reply_remaining(
        &mut self,
        handle: &ReplyHandle,
        now: Time,
    ) -> Result<Duration, ReplyError> {
        self.check_trusted(handle.token().claimed())
            .map_err(|_| ReplyError::Unavailable)?;
        let now = now.max(self.latest).as_millis();
        let left = handle.deadline_ms().saturating_sub(now);
        if left == 0 {
            return Err(ReplyError::Expired);
        }
        self.scope_mut(handle.token())
            .ok_or(ReplyError::Unavailable)?;
        Ok(Duration::from_millis(left))
    }

    pub(crate) fn assign_reply(
        &mut self,
        now: Time,
        handle: &ReplyHandle,
        scope: ResponseScope,
    ) -> Result<(), ReplyError> {
        self.reply_remaining(handle, now)?;
        let slot = self.scope_mut(handle.token());
        *slot.ok_or(ReplyError::Unavailable)? = Some(scope);
        Ok(())
    }

    pub(crate) fn respond(
        &mut self,
        now: Time,
        handle: ReplyHandle,
        payload: Payload,
    ) -> Result<(), ReplyError> {
        self.at(now);
        self.expire(self.latest);
        self.reply_remaining(&handle, now)?;
        self.commit_reply(handle.into_token(), payload)
    }

    fn commit_reply(&mut self, token: ResponseToken, payload: Payload) -> Result<(), ReplyError> {
        let dst = token.claimed();
        let stamp = token
            .channel()
            .filter(|c| self.is_open(dst, *c))
            .map(|c| self.next_stamp(c));
        let data = Data {
            src: self.node_id(),
            dst,
            ttl: self.config.default_ttl,
            class: Class::Response(token.request()),
            channel: stamp,
            payload,
        };
        if dst != self.node_id() {
            self.incoming.record(token, &data)?;
        }
        self.send_response(data);
        self.settle();
        Ok(())
    }

    pub(in crate::node) fn send_response(&mut self, data: Data) {
        if data.dst == self.node_id() {
            self.deliver_here(data, None);
        } else if let Some((peer, _)) = self.next_step(data.dst) {
            self.queue_message(peer, data, None);
        }
    }

    pub(crate) fn close_reply_scope(
        &mut self,
        now: Time,
        closing: ResponseScope,
        payload: &Payload,
    ) -> Result<(), ReplyError> {
        self.at(now);
        self.expire(self.latest);
        let local = self
            .requests
            .pending
            .iter()
            .filter(|(_, p)| {
                matches!(&p.delivery, Delivery::Local { scope, .. } if *scope == Some(closing))
            })
            .map(|(id, p)| ResponseToken::new(p.dst, *id, p.stamp.map(|stamp| stamp.id)));
        let tokens: Vec<_> = self.incoming.outstanding(closing).chain(local).collect();
        let mut result = Ok(());
        for token in tokens {
            result = result.and(self.commit_reply(token, payload.clone()));
        }
        result
    }
}

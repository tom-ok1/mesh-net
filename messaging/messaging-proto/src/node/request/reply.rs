use super::{Class, Data, Delivery, Node, Payload, ResponseToken, Time};
use model::{ReplyError, ReplyHandle};
use std::time::Duration;

impl Node {
    pub(crate) fn check_reply(
        &self,
        handle: &ReplyHandle,
        now: Time,
    ) -> Result<Duration, ReplyError> {
        if handle.is_revoked() {
            return Err(ReplyError::Unavailable);
        }
        let token = handle.token();
        self.check_trusted(token.claimed())
            .map_err(|_| ReplyError::Unavailable)?;
        let grant = if token.claimed() == self.node_id() {
            let pending = self
                .requests
                .pending
                .get(&token.request())
                .ok_or(ReplyError::Expired)?;
            let Delivery::Local { grant, .. } = &pending.delivery else {
                return Err(ReplyError::Unavailable);
            };
            grant
        } else {
            self.incoming.grant(token)?
        };
        if !grant.issued(handle) {
            return Err(ReplyError::Unavailable);
        }
        let remaining = handle
            .deadline_ms()
            .saturating_sub(now.max(self.latest).as_millis());
        if remaining == 0 {
            return Err(ReplyError::Expired);
        }
        Ok(Duration::from_millis(remaining))
    }

    pub(crate) fn respond(
        &mut self,
        now: Time,
        handle: ReplyHandle,
        payload: Payload,
    ) -> Result<(), ReplyError> {
        self.at(now);
        self.expire(self.latest);
        self.check_reply(&handle, now)?;
        let token = handle.token();
        drop(handle);
        self.commit_reply(token, payload)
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
        scope: &model::ResponseScope,
        payload: &Payload,
    ) -> Result<(), ReplyError> {
        self.at(now);
        self.expire(self.latest);
        let local = self
            .requests
            .pending
            .iter()
            .filter(|(_, p)| matches!(&p.delivery, Delivery::Local { grant, .. } if grant.belongs_to(scope)))
            .map(|(id, p)| ResponseToken::new(p.dst, *id, p.stamp.map(|stamp| stamp.id)));
        let tokens: Vec<_> = self.incoming.outstanding(scope).chain(local).collect();
        let mut result = Ok(());
        for token in tokens {
            result = result.and(self.commit_reply(token, payload.clone()));
        }
        result
    }
}

use super::{MessageError, Node, Payload, ResponseToken, Time};
use model::{ReplyError, ReplyGrant, ReplyHandle};

impl Node {
    fn grant(
        &mut self,
        token: ResponseToken,
    ) -> Result<(&mut Option<ReplyGrant>, Time), ReplyError> {
        let me = self.node_id();
        if token.claimed() != me {
            return self.incoming.grant(token);
        }
        let entry = self
            .requests
            .pending
            .get_mut(&token.request())
            .ok_or(ReplyError::Expired)?;
        if entry.dst != me || entry.stamp.map(|stamp| stamp.id) != token.channel() {
            return Err(ReplyError::Unavailable);
        }
        Ok((&mut entry.grant, entry.deadline))
    }

    pub(crate) fn claim_reply(
        &mut self,
        now: Time,
        token: ResponseToken,
    ) -> Result<ReplyHandle, ReplyError> {
        self.at(now);
        self.expire(self.latest);
        self.check_trusted(token.claimed())
            .map_err(|_| ReplyError::Unavailable)?;
        let (slot, deadline) = self.grant(token)?;
        if slot.is_some() {
            return Err(ReplyError::Unavailable);
        }
        let (grant, handle) = ReplyGrant::issue(token, deadline.as_millis());
        *slot = Some(grant);
        Ok(handle)
    }

    pub(crate) fn respond(
        &mut self,
        now: Time,
        handle: ReplyHandle,
        payload: Payload,
    ) -> Result<(), ReplyError> {
        self.at(now);
        self.expire(self.latest);
        let token = handle.token();
        let grant = self
            .grant(token)?
            .0
            .as_ref()
            .ok_or(ReplyError::Unavailable)?;
        if !grant.permits(&handle) {
            return Err(ReplyError::Unavailable);
        }
        drop(handle);
        match self.send_reply(token, payload) {
            Ok(()) | Err(MessageError::NoRoute(_)) => Ok(()),
            Err(_) => Err(ReplyError::Unavailable),
        }
    }

    pub(crate) fn close_reply_scope(
        &mut self,
        now: Time,
        scope: &model::ResponseScope,
        payload: &Payload,
    ) {
        self.at(now);
        self.expire(self.latest);
        let local = self
            .requests
            .pending
            .iter()
            .filter(|(_, p)| p.grant.as_ref().is_some_and(|g| g.belongs_to(scope)))
            .map(|(id, p)| ResponseToken::new(p.dst, *id, p.stamp.map(|stamp| stamp.id)));
        let tokens: Vec<_> = self.incoming.outstanding(scope).chain(local).collect();
        for token in tokens {
            let _ = self.send_reply(token, payload.clone());
        }
    }
}

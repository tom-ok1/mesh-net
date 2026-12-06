//! A link faster than anything a node gives it: every frame it takes is sent at once.

use messaging_proto::{Core, LinkId, Time};

/// The frame link `link` takes at `now`, which is sent before the next is asked for.
pub(crate) fn poll_transmit(core: &mut Core, now: Time, link: LinkId) -> Option<Vec<u8>> {
    let (sending, bytes) = core.poll_transmit(now, link)?;
    core.sent(now, sending);
    Some(bytes)
}

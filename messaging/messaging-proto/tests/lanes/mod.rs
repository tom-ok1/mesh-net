//! A link with one sender for every lane, as the runtime and the simulator run them.

use messaging_proto::{Core, LANES, LinkId, Time};

/// The frame link `link` takes at `now`: the first a lane offers, in `LANES` order.
pub(crate) fn poll_transmit(core: &mut Core, now: Time, link: LinkId) -> Option<Vec<u8>> {
    LANES
        .into_iter()
        .find_map(|lane| core.poll_transmit(now, link, lane))
}

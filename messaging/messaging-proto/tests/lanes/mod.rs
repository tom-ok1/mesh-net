//! A link with one sender for every lane, as the runtime and the simulator run them.

use messaging_proto::{LANES, LinkId, Node, Time};

/// The frame link `link` takes at `now`: the first a lane offers, in `LANES` order.
pub(crate) fn poll_transmit(node: &mut Node, now: Time, link: LinkId) -> Option<Vec<u8>> {
    LANES
        .into_iter()
        .find_map(|lane| node.poll_transmit(now, link, lane))
}

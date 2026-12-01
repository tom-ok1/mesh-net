//! `meshd status` (docs/adr/0045): asks a running meshd for `GetStatus` on its
//! socket and writes the answer for a person to read.

use std::collections::BTreeSet;
use std::fmt::Write as _;
use std::path::Path;
use std::time::Duration;

use api_grpc::mesh::v1 as pb;
use api_grpc::mesh::v1::mesh_client::MeshClient;
use tonic::Code;
use tonic::transport::Endpoint;

use crate::cli::Failure;

/// How long `meshd status` waits for the socket to take its connection, and then
/// for the answer: a meshd that is stuck is what it is asked about.
const ANSWERS_WITHIN: Duration = Duration::from_secs(5);

/// Calls `GetStatus` on the meshd that serves on `socket`.
///
/// # Errors
///
/// A [`Failure`] that names the socket: nothing serves on it, the call failed, or
/// no answer came within 5 s.
pub async fn fetch(socket: &Path) -> Result<pb::NodeStatus, Failure> {
    let cannot = |what: &str, e: &dyn std::fmt::Display| {
        Failure::new(format!("{what} {}: {e}", socket.display()))
    };
    let path = std::path::absolute(socket).map_err(|e| cannot("cannot find", &e))?;
    let channel = Endpoint::from_shared(format!("unix:{}", path.display()))
        .map_err(|e| cannot("cannot name", &e))?
        .connect_timeout(ANSWERS_WITHIN)
        .timeout(ANSWERS_WITHIN)
        .connect()
        .await
        .map_err(|e| cannot("no meshd answers on", &e))?;
    let status = MeshClient::new(channel)
        .get_status(pb::GetStatusRequest {})
        .await
        .map_err(|e| match e.code() {
            Code::Cancelled | Code::DeadlineExceeded => cannot(
                &format!("no status within {} s from", ANSWERS_WITHIN.as_secs()),
                &e.message(),
            ),
            _ => cannot("meshd refused the status on", &e.message()),
        })?;
    Ok(status.into_inner())
}

fn counters(status: &pb::NodeStatus) -> Vec<(&'static str, u64)> {
    let m = status.messaging.unwrap_or_default();
    let c = status.coordination.unwrap_or_default();
    vec![
        (
            "messaging.publishes_without_subscriber",
            m.publishes_without_subscriber,
        ),
        ("messaging.links_refused", m.links_refused),
        ("messaging.notices_dropped", m.notices_dropped),
        ("messaging.announcements_dropped", m.announcements_dropped),
        (
            "messaging.frames_unsent_at_link_end",
            m.frames_unsent_at_link_end,
        ),
        ("messaging.links_ended_full_queue", m.links_ended_full_queue),
        ("messaging.publishes_dropped", m.publishes_dropped),
        ("messaging.requests_timed_out", m.requests_timed_out),
        (
            "messaging.requests_timed_out_early",
            m.requests_timed_out_early,
        ),
        (
            "messaging.request_retransmissions",
            m.request_retransmissions,
        ),
        ("messaging.responses_unmatched", m.responses_unmatched),
        ("messaging.responses_stale", m.responses_stale),
        ("messaging.notifications_stale", m.notifications_stale),
        ("messaging.notifications_unopened", m.notifications_unopened),
        ("messaging.messages_old_run", m.messages_old_run),
        ("messaging.messages_untrusted", m.messages_untrusted),
        ("messaging.frames_unroutable", m.frames_unroutable),
        ("messaging.frames_malformed", m.frames_malformed),
        ("messaging.lsas_replaced", m.lsas_replaced),
        ("messaging.lsas_expired_unsent", m.lsas_expired_unsent),
        (
            "messaging.request_copies_replaced",
            m.request_copies_replaced,
        ),
        ("messaging.responses_replaced", m.responses_replaced),
        ("messaging.request_copies_expired", m.request_copies_expired),
        ("messaging.request_copies_ended", m.request_copies_ended),
        ("messaging.lsa_requests_sent", m.lsa_requests_sent),
        ("messaging.lsa_requests_answered", m.lsa_requests_answered),
        ("messaging.lsa_requests_forwarded", m.lsa_requests_forwarded),
        ("messaging.lsa_requests_dropped", m.lsa_requests_dropped),
        ("coordination.entities_dropped", c.entities_dropped),
        ("coordination.creates_dropped", c.creates_dropped),
        ("coordination.cancels_dropped", c.cancels_dropped),
        ("coordination.statuses_dropped", c.statuses_dropped),
        ("coordination.answers_dropped", c.answers_dropped),
        ("coordination.undecodable", c.undecodable),
        ("coordination.unsubscribed", c.unsubscribed),
        ("coordination.bodies_undecodable", c.bodies_undecodable),
    ]
}

/// The status as `meshd status` prints it: the node, one line for each other
/// node it knows of with how it stands to it, what it holds open, and the counts
/// that are not zero. A reachable node's line ends with the adjacent node its route
/// goes through and the route's cost, and an adjacent node's with what the adjacency
/// costs (docs/adr/0048).
///
/// ```
/// use api_grpc::mesh::v1::{Adjacency, MessagingCounters, NodeStatus, Route};
///
/// let status = NodeStatus {
///     id: 1,
///     adjacent: vec![2],
///     adjacencies: vec![Adjacency { node: 2, cost: 4 }],
///     reachable: vec![2, 300],
///     routes: vec![Route { node: 2, via: 2, cost: 4 }, Route { node: 300, via: 2, cost: 8 }],
///     known: vec![1, 2, 300],
///     subscriptions: 2,
///     messaging: Some(MessagingCounters { links_refused: 3, ..Default::default() }),
///     ..NodeStatus::default()
/// };
/// assert_eq!(
///     meshd::status::render(&status),
///     "node 1\n\
///      nodes: 1 adjacent, 2 reachable, 3 known, 0 discovered\n\
///      \x20     2  adjacent  reachable  via 2, cost 4, adjacency 4\n\
///      \x20   300  -         reachable  via 2, cost 8\n\
///      subscriptions 2, pending requests 0, open channels 0\n\
///      counts since start, but those at zero:\n\
///      \x20 messaging.links_refused  3\n"
/// );
/// ```
#[must_use]
pub fn render(status: &pb::NodeStatus) -> String {
    let mut text = String::new();
    let _ = writeln!(text, "node {}", status.id);
    let _ = writeln!(
        text,
        "nodes: {} adjacent, {} reachable, {} known, {} discovered",
        status.adjacent.len(),
        status.reachable.len(),
        status.known.len(),
        status.discovered.len()
    );
    let others: BTreeSet<u32> = [
        &status.adjacent,
        &status.reachable,
        &status.known,
        &status.discovered,
    ]
    .into_iter()
    .flatten()
    .copied()
    .filter(|id| *id != status.id)
    .collect();
    for id in others {
        let adjacent = if status.adjacent.contains(&id) {
            "adjacent"
        } else {
            "-       "
        };
        let reachable = if status.reachable.contains(&id) {
            "reachable"
        } else {
            "unreachable"
        };
        let route = status
            .routes
            .iter()
            .find(|route| route.node == id)
            .map(|route| format!("via {}, cost {}", route.via, route.cost));
        let adjacency = status
            .adjacencies
            .iter()
            .find(|adjacency| adjacency.node == id)
            .map(|adjacency| format!("adjacency {}", adjacency.cost));
        let costs: Vec<String> = route.into_iter().chain(adjacency).collect();
        let costs = if costs.is_empty() {
            String::new()
        } else {
            format!("  {}", costs.join(", "))
        };
        let _ = writeln!(text, "  {id:>5}  {adjacent}  {reachable}{costs}");
    }
    let _ = writeln!(
        text,
        "subscriptions {}, pending requests {}, open channels {}",
        status.subscriptions, status.pending_requests, status.open_channels
    );
    let counted: Vec<_> = counters(status)
        .into_iter()
        .filter(|(_, count)| *count > 0)
        .collect();
    if counted.is_empty() {
        let _ = writeln!(text, "counts since start: all at zero");
    } else {
        let _ = writeln!(text, "counts since start, but those at zero:");
        for (name, count) in counted {
            let _ = writeln!(text, "  {name}  {count}");
        }
    }
    text
}

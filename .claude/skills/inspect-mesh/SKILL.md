---
name: inspect-mesh
description: Investigate a running meshd node from the shell, without restarting it or changing its configuration, by asking it for its status, links, routes, link state, peer candidates and log. Use when a node does not link, a message does not arrive, two nodes disagree about the mesh, a link looks slow, or when asked what a running node is doing.
---

# inspect-mesh

A running meshd answers these questions on its admin socket, a Unix socket apart
from the one applications use. Every command below takes the node as
`--admin-socket <path>` or `--config <file>` (the socket under `[admin]`); the
socket under `[node]` refuses them as UNIMPLEMENTED. Each but `logs` finishes or fails within 5 s, asks nothing, and with `--json` prints one JSON value on stdout;
`logs` prints one a line until `--for` has passed. A failure is one line on stderr,
nothing on stdout but what `logs` had printed, and a failing exit status.
Read `--json`; the text output is for people and its shape may change.

| Question | Command | Answer (admin.proto) |
|---|---|---|
| What does the node see, and what did it drop? | `meshd status --json` | `NodeStatus` |
| Whom is it linked to, and how is each link doing? | `meshd links --json` | `ListLinksResponse` |
| Where does it believe a message should go? | `meshd routes --json` | `ListRoutesResponse` |
| What did each node advertise? | `meshd lsdb --json` | `LinkState` |
| Why does it link, or not link, to a peer? | `meshd peers --json` | `ListPeerCandidatesResponse` |
| All five at once, for a report | `meshd dump` | one object keyed by command |
| What is it doing now, and what just happened? | `meshd logs --for 10s --json` | `LogEvent`, one a line |

The fields are those of `api/api-grpc/proto/mesh/admin/v1/admin.proto`, under the same
names, and its comments say what each means. An absent field is `null`. A uint64
is a plain number: `link_state_digest` and `run` exceed 2^53, so compare them as
text or with a reader that keeps integers exact (jq 1.7 or later, Python), not
with JavaScript numbers.

## Rules

- Always give `meshd logs` a `--for`. Without it the command never ends.
- Start with `status` and `dump`, which cost nothing, and reach for `logs` at
  DEBUG only for the target the question is about. A DEBUG stream costs the node
  work while it is open (measured: 5 to 13% on a publish round trip with two
  targets at DEBUG) and nothing once it ends.
- Nothing here changes the node. No command sets a log level or leaves a filter
  behind, so there is nothing to undo, and killing a command is safe.
- Ask every node involved. Most questions are answered by the difference between
  two nodes' answers.

## Reading the log

    meshd logs --admin-socket a-admin.sock --recent 200 --for 1s --json
    meshd logs --admin-socket a-admin.sock --filter 'messaging_runtime=debug' --for 10s --json

`--recent N` replays first what the node kept: its last 1024 events at INFO and
above, so a link that came up or a message dropped with its reason before you
connected is still there. `--filter` takes `target=level` directives separated by
commas; a bare level is the default for every target but those of the gRPC stack
that carries the stream (`h2`, `hyper`, `tonic`, `tower`), which no stream can
watch and the node refuses by name. The targets are
`messaging_runtime`, `messaging_link_quinn`, `coordination_node` and `meshd`. Each line
holds `record` or `skipped`, the other `null`; `"skipped":{"count":N}` says the
reader was slower than the node and missed N events there.

## Symptoms

**A node does not link to a peer.** `meshd peers --json` on the node that should
dial. Read `last_failure` first, whatever the state: `DIAL_FAILURE_UNREACHABLE`
(address, firewall, the peer is down) or `DIAL_FAILURE_UNTRUSTED` (membership
records or keys). The candidate's `state` says what holds the dial back:
`CANDIDATE_STATE_WAITING` (dialed again in `retry_in_ms`); `NO_ADDRESS` (discovery
heard of it but no address it can dial); `FULL` (the neighbour limit);
`NOT_SELECTED` (with `topology = "fixed"`, the lower id dials; with "adaptive",
the default, this node has not picked the peer to dial now, which is also what a
discovered peer shows after a failed dial until it is picked again; a static
address reached the peer already, or is this node's own). No candidate at all means no static address
and nothing discovered: check `discovered` in `status`. Then
`meshd logs --recent 200 --for 1s --json` for the `dial` spans and their failures.

**A link is up but nothing arrives.** `meshd links --json`: `two_way` false means
the peer has not heard this node's Hello, so the link carries nothing yet;
`heard_ago_ms` growing means the peer went silent. `queued_frames` and
`queued_bytes` growing mean the link is not draining. `transport` gives the
round trip (`rtt_us`), `lost_packets` against `sent_packets`, and the congestion
window.

**A message to a node does not arrive.** `meshd routes --json` on the sender: no
route to the destination means the sender does not believe it reachable. Follow
`next_hop` node by node, asking each for its route. Then the counters in
`status` (`messaging` and `coordination`): every count is something dropped,
timed out or sent again, named for its reason. Take `status` twice and compare to
see which count moves.

**Nodes disagree about the mesh.** Compare `link_state_digest` in `status` across
nodes. Equal digests mean equal link state versions. Where they differ,
`meshd lsdb --json` on both: the record whose `sequence` or `run` differs is the
one that has not arrived, and `age_ms` says how long each node has held its
version. A record's `attachments` are what that node advertised: for each of its
interfaces the `links` there, each with `peer`, `peer_attachment` and `cost`, which
is what routes are computed from. Of the costs the two ends state for a link the
larger counts.

**A subscription gets nothing.** `meshd lsdb --json`: the subscriber's record must
list the pattern under `subscriptions` on the publisher's node. Then
`meshd logs --filter 'messaging_runtime=debug,coordination_node=debug' --for 10s
--json` on the publisher while it publishes: `publish sent`, or
`publish without subscriber`.

## A report

    meshd dump --admin-socket a-admin.sock > a.json
    meshd logs --admin-socket a-admin.sock --recent 1024 --for 1s --json > a.log.jsonl

Take both from every node involved, close together in time.

# Architecture

Crate boundaries. Crate names and boundaries are enforced by `harness/arch.toml`.

## Layers

| Layer | What it does | What it knows | Directory |
|-------|--------------|---------------|-----------|
| Application | Uses coordination, embedded in Rust or through meshd | Its domain types | other repositories |
| API | One node served over gRPC on a Unix domain socket, and the contract mesh.proto | Type names, which it hashes into kinds; bodies are opaque | `api/` |
| Coordination | Entities and tasks | That an entity has an owner and a version, that a task has a state | `coordination/` |
| Messaging | Links, identity, membership, dissemination | Nodes, links, routes; payloads are opaque | `messaging/` |
| Model | What coordination and messaging share: the plain values of the messaging contract and the port `Messaging`, a messaging node as its owner sees it | Node ids, topics, events; no frame, no link, no async runtime | `model/` |

    api  ->  coordination  ->  model  <-  messaging

The layer of a crate is the directory it lives in. Dependencies point downward only,
and any crate may depend on a crate of the model layer. A coordination crate reaches
the messaging layer only through the contract crates messaging-node and messaging-sim,
dev dependencies included, and through messaging-link-memory as a dev dependency only
(R-017, `cargo xtask arch-check`). The same holds for a crate of the API layer, whose
entries in `harness/arch.toml` also leave messaging-node out of what it ships.

## Model crates (`model/`)

| Crate | Role | May depend on (workspace) |
|-------|------|---------------------------|
| model | The plain values of the messaging contract: `NodeId`, a node's assigned number, `Topic`, `Pattern`, `Subscriptions`, `MAX_PAYLOAD_LEN`, and what `next` returns: `Event`, `ChannelId`, `RequestId`, `ResponseToken`. The port `Messaging`, one messaging node as its owner sees it, with `NextEvent`, `Status`, `Counters`, `RequestError` and `RuntimeError`. Pure, no encoding, no async runtime | — |
| model-testkit | Test support every layer may take as a dev-dependency, and only so (`harness/arch.toml`): `contract`, the promises of the port `Messaging` as functions over nodes a test arranged; `Running`, which turns several nodes of the port in one test on tokio's clock; and `capture`, a `tracing` subscriber that keeps each span and event a test emits | model |

## Messaging crates (`messaging/`)

| Crate | Role | May depend on (workspace) |
|-------|------|---------------------------|
| messaging-wire | Frame encoding/decoding, `MeshId` and the encoding of a `MemberRecord`. Pure. | model |
| messaging-identity | Node keys, the `Issuer` that signs member records, and `Membership`, the members of one mesh, which checks what a member signs. Pure. | messaging-wire |
| messaging-proto | Protocol state machines. Sans-IO. | model, messaging-wire, messaging-identity |
| messaging-link | Link contract (traits/types) every transport implements | — |
| messaging-link-tls | TLS 1.3 for links: the config QUIC uses, and `Secured`, which turns any raw channel into an authenticated, encrypted link with lanes | messaging-link, messaging-identity |
| messaging-link-quinn | QUIC implementation of messaging-link | messaging-link, messaging-link-tls, messaging-wire, messaging-identity |
| messaging-link-memory | In-memory implementation of messaging-link for tests: raw channels and a beacon between nodes of one process, with a range table that can change while they run. No socket, no keys, no seed | messaging-link |
| messaging-runtime | Drives messaging-proto over any messaging-link: `LinkRuntime`, which implements model's `Messaging` over a link | model, messaging-proto, messaging-link, messaging-wire, messaging-identity |
| messaging-sim | Deterministic simulator driving messaging-proto directly | messaging-proto, messaging-wire, messaging-identity |
| messaging-node | The composition: builds a running node, a `Box<dyn Messaging>`, and picks concrete link(s); embeddable | model and all product crates of the messaging layer except messaging-sim |

```
model ← messaging-wire ← messaging-identity ← messaging-proto ← messaging-runtime ← messaging-node
                                                     ↑                  ↑                  ↑
                                               messaging-sim     messaging-link ← messaging-link-tls ← messaging-link-quinn
                                                                        ↑
                                                              messaging-link-memory   (tests: through start_with)
model ← messaging-proto (Counters), messaging-runtime and messaging-node (the port Messaging)
```

## Coordination crates (`coordination/`)

| Crate | Role | May depend on (workspace) |
|-------|------|---------------------------|
| coordination-proto | Envelopes, their codec, the entity and task stores and the engine; the traits an application's types implement, protobuf messages derived with prost, and the body format, one protobuf message per body. Sans-IO | model |
| coordination-sim | Deterministic: one coordination-proto engine per node of a messaging-sim network | coordination-proto, messaging-sim, model |
| coordination-node | The composition: `start(Config)` builds a mesh node over QUIC and drives the engine over it, and `start_on` does the same on a `Box<dyn Messaging>`, such as the node the caller built with messaging-node; its one loop owns that node and calls it; its `CoordinationHandle` is the interface applications program against, and an application reads entities through its subscriptions (`subscribe`); besides the typed entry, a raw server (`serve_raw`) and a raw task client (`task_client_raw`) work over kinds and bytes for a caller that holds no type, such as meshd | model, coordination-proto, messaging-node; messaging-link-memory in tests |

```
model           ← coordination-proto ← coordination-sim
                                     ← coordination-node
model           ← coordination-sim, coordination-node
messaging-sim   ← coordination-sim
messaging-node  ← coordination-node
messaging-link-memory ⇠ coordination-node   (dev dependency only)
```

An application of the coordination layer depends on coordination-node only and starts
with one call, `coordination_node::start(Config)`; `Config` holds what a node must be
told to join a mesh (key, listen address, the mesh's id, its issuer's public key and
the member records, static dials, discovery) and, in one field, `tuning`, what tunes
one: the peering config (discovery's timing, the neighbour limit, and the one backoff
that paces every dial, static or discovered), the protocol's timing and limits, the
send window of a link and the preference of each interface, each at messaging-node's
default unless changed. `Tuning::validate` says,
without starting a node, what `start` would refuse. Its own link an application
builds with messaging-node and passes to `start_on`. coordination-node re-exports
from messaging-node and model only the types its own signatures name, those of
`Tuning` among them, `Issuer`, which signs a record, and `public_key`, which turns a
seed into the public key a record holds; `generate_seed` gives a fresh seed. An
application in another language runs meshd instead (API crates, below).

A node's `NodeId` is the number the issuer of its mesh gave it in a member record, a
`u16`, in every layer and on the wire; its Ed25519 key proves only that it owns that
number. A node holds the records of its mesh in a `Membership`: it
takes a link, an LSA, a Publish or an announcement only from a key or a node a
record holds, and every signature it makes or checks covers the mesh's id.

coordination-node reads its own clock and OS randomness in `src/sys.rs`, as messaging-runtime
does in its own, for the task ids and for `generate_seed`, which is where meshd's
`keygen` gets its seed; no other coordination file does (R-001, R-002), but the netns harness's
`examples/ddil_process/link_layer.rs`, which reads the wall time to stamp a diagnostic file.

## API crates (`api/`)

| Crate | Role | May depend on (workspace) |
|-------|------|---------------------------|
| api-grpc | The contract of meshd: `proto/mesh/v1/mesh.proto` (package `mesh.v1`) and the tonic client and server stubs generated from it when the crate is built, by protox, a protobuf compiler written in Rust, so no build needs `protoc`. No logic | — |
| meshd | The daemon: a library, `MeshService`, that implements `mesh.v1.Mesh` over a `CoordinationHandle` and `serve`s it on a Unix domain socket, and the binary `meshd`, which starts one node with `coordination_node::start` from its command line and its configuration file and serves it, makes a seed file, and prints the status of a running meshd | api-grpc, coordination-node; messaging-node and messaging-link-memory in tests |

```
api-grpc ← meshd → coordination-node
messaging-node, messaging-link-memory ⇠ meshd   (dev dependencies only)
```

One meshd is one node: one key, one `NodeId`, and the runner it polls itself. It is
told what `Config` holds, its tuning included, and the socket path, on its command
line, in the TOML file `--config` names, or both: a flag wins over the file, the file
over the defaults, and `--member`, `--members-file` and `--dial` add to the file's
lists. A key the file may not hold is an error, and
`api/meshd/examples/meshd.toml` holds every key at its default. `meshd check-config`
reads what `run` would, says which number the records give the node and whether
`run` would take the rest, without starting a node and without checking a signature;
`meshd keygen` writes a fresh seed in a file of mode 0600 that must not exist, and
prints its public key; `meshd public-key` prints the public key of a seed, and
`meshd issue` signs a member record and keeps it in a ledger, which refuses a number
for a second key and a key for a second number; `meshd status`
calls `GetStatus` on a running meshd's socket and prints the answer. `meshd run`
warns when others than its owner can read its seed file. Who may open the socket may use the node; there is no TCP
listener. meshd holds no type: a request names a type by its protobuf full name,
meshd hashes it into the kind, and a reading call fills in the name of each record
whose kind is one the client declared. It maps each call to the raw interface of
coordination-node (`publish_entity_raw`, `entities_raw`, `subscribe`,
`task_client_raw`, `cancel_task`, `serve_raw`) and never decodes a body. `GetStatus`
is `messaging_status` and `counters` as they are: the nodes adjacent, reachable,
known and discovered, and each count of what the two layers dropped, timed out or
sent again since the node started. Its streams
are built inside each call; nothing is spawned. A client in another language is
generated from mesh.proto by that language's own tools; the repository ships the
contract, not the clients. meshd is the one product crate that installs a tracing
subscriber (R-019): `meshd run` logs on stderr what it and the
crates below it emit, filtered by `--log-filter`, else `RUST_LOG`, else the file's
`filter` under `[log]`, else `info`, as text or, with `--log-format json`, one JSON
object a line. Its library, the
service, installs nothing.

## The messaging contract

Embedders program against model's port `Messaging`, which messaging-node re-exports
with the values it names (`Event`, `Topic`, `Pattern`, `Status`): `subscribe` and
`unsubscribe` to exact or prefix patterns, and `publish` on a topic to the nodes that
subscribe to it, along a delivery tree every node computes from its LSDB. A node also sends requests, which it retries until they are answered,
reach their deadline or are given up (`abandon`), notifications and
responses, and orders what arrives on the channels it opened (`request`, `notify`,
`respond`, `open_channel`, `close_channel`). They embed messaging-node in their own process. Whoever uses a node
owns it, a `Box<dyn Messaging>`: the requests return at once, and the node runs while
its owner awaits `next`, which returns the next `Event`. There is no
handle to clone and no queue between the node and its owner; an embedder that sends
from several tasks puts its own channel in front.
An event says how what it carries arrived and how far its node can be trusted: a
notification names the sender it claims, a publish its verified origin and topic. The same values, without any frame, and the port are model, which
every layer may name; a crate above the messaging layer names no other messaging
crate but messaging-node and messaging-sim.

messaging-runtime's `LinkRuntime` is the one implementation of `Messaging`.
coordination-node's `start_on` takes any `Box<dyn Messaging>`, so the promises
of a node and of the delivery of a publish bind every implementation. model-testkit's
`contract` checks them on the port, and the tests of messaging-runtime and messaging-node
run it on `LinkRuntime` over an in-memory net and on the node `start_with` builds.
The tests of messaging-proto and messaging-sim check the decisions behind them, and the
other tests of `LinkRuntime` check that it carries those decisions into I/O and back.

## <a id="sans-io"></a>Sans-IO

messaging-proto contains state machines only. Everything nondeterministic enters as an input
and leaves as an output:

- inputs: received frames, link up/down events, timer expiries, the current time, random values
- outputs: frames to send, timers to arm, payloads to deliver, links to open/close,
  and a diagnostic for each message dropped, including each frame the
  queue of a peer replaces, drops or leaves unsent

This is what makes deterministic simulation (messaging-sim) and model checking possible.
Enforced at three levels: dependencies (R-011, arch-check), std APIs named in pure crates
(R-016, ast-grep), and forbidden calls anywhere outside sanctioned sites (R-001..R-005, clippy).

messaging-proto exposes one machine, `Core`, the one thing messaging-runtime and
messaging-sim drive. It is built from what a node is told (`CoreConfig`: its key, the
members of its mesh, the protocol and peering configs, when it started, its run and the
seed of its randomness), and holds, out of its drivers' reach, the node's `Node`
(links, adjacencies, routes, messages) and its `Peering` (whom to link to). It names each
link as it comes up, admits or refuses it, and says which link to close and why (dead, a
queue past its limit, replaced by a rival); its drivers turn its outputs into I/O and
back. messaging-sim restarts a node in place with `restart`, a fresh `Node` in a new run
on the links and the `Peering` it had.

What `Core` says leaves it three ways. `poll_output` gives what its drivers carry out:
dials, closes with their reason, announcements and diagnostics. `poll_event` gives what
the owner of the node is handed, in the order the node produced it; the queue is the
core's, so an `unsubscribe` drops from it each publish that no pattern still held
matches, and no driver keeps an event of its own. `poll_transmit` gives the next frame a
link takes, and a driver asks for one when the link has room for it: the runtime once
the writer of the link took the frame before, the simulator while the link is not busy
sending past the current millisecond. The nodes reachable, whether an `abandon` ended a
request, and every count `Status` reports are the core's, but for the notices and
announcements the runtime could not queue and the frames the writer of a link still held
when the link ended.

What is true of a link is held once, in the ledger `Links` that `Node` owns: its peer,
the attachment it runs over, the node that dialed it, its Hello state (unheard, one-way
or two-way), when it last heard the peer, and when it became adjacent, the first time it
is two-way once a frame it carried has been handled. A link enters the ledger when
`Peering` admits it and leaves when `Core` ends it. The node runs no Hello on a link to
itself, nor on a link that it closed and `Core` has yet to end. `Core` lends the ledger to
`Peering` on each call. `Peering` reads it to count neighbours, find a rival and judge
whether a link that went down was stable, and keeps only what dialing owns: the dial
targets each link serves, and the rivals it replaced that `Core` has yet to end.

Every link to one peer belongs to one adjacency, which is up while one of its links is
two-way. What waits for the peer (LSAs, LSA requests, requests, responses, notifications,
publishes) waits once, in the queue of the adjacency, within the byte limits
`link_message_bytes` and `link_publish_bytes`. Only the selected link takes from it: of
the two-way links to the peer, the one of the highest preference, a number `Core` is
given with each link in `link_up`; on a tie the selection stays where it is, or else
falls on the lowest. It moves as soon as a link of a higher preference becomes two-way or
the selected one ends, without waiting for a frame the link it leaves is still sending,
and that link takes its own Hellos only from then on. What it was still sending arrives
after newer frames: a publish late and out of order, a channel notification dropped as
stale, a response with no payload, which ends its request. A link of a lower preference
is not closed for one of a higher: it stays up, and the selection falls back to it when
the other ends. So a link that ends while another stays two-way leaves nothing behind. The queue ends, and what it held is counted unsent,
when the last link to the peer ends; messages that pass their limit end every link to the
peer. An LSA goes once to each adjacent peer but the one it came from, the LSDB to a peer
that becomes adjacent and again when a link that carried an LSA to it ends while it stays
adjacent, since what that link took may not have arrived, and a request is sent again
when the peer it went through is no longer adjacent.

messaging-proto alone decides the lane each frame rides. Hellos ride `LIVENESS`, alone. LSA requests, LSAs,
messages and publishes ride `ORDERED`, and the queue offers them in that order, so a
message or a publish never overtakes an LSA that waited for the same peer. An LSA queued
while a long message is crossing waits until that message has crossed. A lane of a link
sends one frame at a time, and `Core` holds which lanes are sending, in the ledger with
the rest of what is true of the link: `poll_transmit` gives the next frame of a lane that
is not sending together with a `Sending`, the lane sends nothing more until its driver
gives that `Sending` back in `sent`, and so a Hello does not wait behind a long message.
A `Sending` is made only by `Core` and cannot be copied, so a driver can neither free a
lane it did not send on nor free one twice; a restart keeps the lanes that were sending,
whose frames are still on their links. messaging-runtime hands each frame, with its
`Sending`, to the writer of the lane of the link with that number, which gives the
`Sending` back once it has written the frame. That every lane of `LANES` is a lane of a
link is checked when messaging-runtime is compiled. messaging-sim models a link with a
rate as lanes that share it: the lanes with a frame on the link each send at an equal
share of the rate, and a frame's `Sending` goes back once the frame has crossed. On a
link without a rate every frame crosses at once.

## <a id="tracing"></a>Tracing

Each node traces itself, and the ids the protocol carries join the traces of several
nodes. The pure crates of R-016 and the link contract messaging-link
name no `tracing` or `log` crate (R-018): what they drop or fail at leaves as a value
or an error. messaging-proto and coordination-proto name each message they drop, and
why, in an `Output::Diagnostic`; a count grows only with one, and the simulators
keep them per node (`diagnostics(i)`). The crates that emit are the ones that drive
them or do I/O:
messaging-runtime, messaging-link-quinn and coordination-node depend on `tracing`,
without its proc macros. The subscriber stamps
and times what they emit; no crate reads a clock for it. No product crate installs a
subscriber or an exporter (R-019): the application chooses one, and tests may install
one through a dev dependency. The one exemption is meshd, an application itself,
which installs a `fmt` subscriber on stderr. The worked example is the node process,
`coordination/coordination-node/examples/ddil_process/trace.rs`, which writes one line
an event on stderr.

## <a id="links"></a>Links are swappable

A *link* is a point-to-point connection between two neighbouring nodes. QUIC (quinn)
is the first implementation; others (raw UDP, radio, serial, in-memory) must be addable
without touching messaging-proto or messaging-runtime.

- messaging-link defines the contract and knows no transport (R-012 forbids quinn/rustls/socket2 there).
- messaging-runtime is generic over the contract and may not depend on any concrete link (R-012).
- Only messaging-node (the composition) names a concrete link.
- messaging-sim does not use links at all; it models the network below messaging-proto (R-013).
- Finding neighbours follows the same split: messaging-link defines the
  `Beacon` contract (datagrams and attachment events per attachment, an attachment being
  where the node attaches to a network: an OS interface for the QUIC beacon), messaging-proto's
  `Peering`, present on every node with a beacon or without, decides every dial, of a static
  address or of one address of a discovered peer, enforces the neighbour limit, and keeps at most one link
  to a peer per attachment: of two the same end dialed the newer, else the one the node with
  the lower id dialed, so both ends close the same one. Of two nodes that hear each other
  and share no link, the one with the lower id dials. A node also dials a peer it has a
  link to, whichever id is lower, over an attachment it hears the peer on whose preference
  is higher than that of every link to the peer, in any Hello state, when no link to the
  peer runs over that attachment and no dial of the peer is in flight. The links it had
  stay up. The beacon gives each attachment its preference as the attachment comes up,
  and that preference decides only this dial; the preference of each link alone decides
  which link carries what waits. When both ends rank the attachment above their link, both
  may dial it at once, and the rule above keeps the same one of the two links on both
  ends. The neighbour limit counts peers, not links, so a node at its limit still dials
  and admits such a link. A node at its limit announces no addresses, though, so it cannot
  be dialed this way, while it can still dial its peers so. A dial of a discovered peer
  names one address: the first of the attachment of the highest preference, and of
  attachments of one preference, of the one heard last. A link it brings up whose
  transport names no attachment counts as running over that attachment. When the dial fails, or reaches another
  peer than the one it names, which `Core` refuses, `Peering` dials at once the peer's
  next address on an attachment it would still start a dial of the peer over, and backs
  off once no such address is left.
  messaging-runtime executes what it decides (one connect attempt to the address a dial names, refusals, closes) and reports back
  which links came up, failed or went down, and why a dial failed: it reached no one,
  an address it cannot decode included, or its handshake failed for a key one end does
  not trust; the concrete beacon (IPv6
  link-local multicast in messaging-link-quinn) is chosen by messaging-node. messaging-sim
  executes the same decisions, and answers a dial as reaching no one or as refused for a key.
- Each dial target has its own backoff, jittered, from `backoff_min_ms` up to
  `backoff_max_ms`. A link that went down young doubles it; one that stayed adjacent for
  `stable_link_ms` starts it over and is dialed again at once. A discovered peer that could
  not be reached doubles it and is tried again at its next announcement. A peer the node has
  a link to, dialed over an attachment of a higher preference, waits out its backoff
  instead, whatever it announces. The announcements of a peer the node has a link to do
  not expire, so an address of it that no longer answers is tried again each time its
  backoff ends, in the end every `backoff_max_ms`, for as long as the link lasts. A static address
  that could not be reached doubles it only up to `probe_max_ms`, so it is probed at least
  that often and its link comes back within about that of the address, and it leaves the
  peer it reached last to discovery until it reaches that peer again; an attachment that
  comes up or changes its addresses dials it at once and starts its backoff over. A static
  address whose handshake failed for a key waits `backoff_max_ms` each time: only a change
  of configuration mends it.

An embedder can also supply its own raw channels and beacon through messaging-node's
`start_with` and `start_with_static`. messaging-link-memory
is such a pair, in memory: tests above the link run the real messaging-proto, messaging-runtime
and TLS over it without binding a socket. The channels
carry bytes only; messaging-node secures each one with the same TLS 1.3 as QUIC
(messaging-link-tls), so the embedder never handles keys, and messaging-node still names no
concrete link there.

The contract: a link is a message-oriented connection to one peer, and exists only once
that peer is authenticated and trusted. It carries `Lane::COUNT` numbered lanes, which mean
nothing to the link: inside a lane messages are reliable and keep their order, lanes do not
wait for each other (a message on one lane is delivered while a long message on another is
still crossing), and no order holds across lanes. Its sender hands out a sender for a lane
(`LinkSender::lane`); two senders of one lane deliver whole messages, each its own in order.
Its one receiver takes the messages of every lane and does not say which lane a message came
on. A message is at most `MAX_MESSAGE_LEN` bytes, and the link never decodes it. A raw channel
is one ordered pipe, a `LaneSender`; `Secured` gives it lanes: a lane cuts each message,
behind its length, into pieces of at most 512 bytes, writes each to TLS as lane, length and
bytes and flushes it on its own, so the pieces of the lanes that send take turns on the
channel, and the receiver reassembles each lane apart. QUIC carries each lane on a stream of
its own. Lane 0 rides the bidirectional stream that the acceptor opens once its handshake is
done and whose first byte, the preamble, tells the dialer the link is up; any other lane opens
a unidirectional stream with its first message, and the stream's first byte is the lane's
number. A peer may open one stream for each lane and no more, the receiver holds at most one
message of each lane, and a stream that names a lane past the last or one already open, or a
length over the limit, ends the link. The lanes that send take turns on the congestion window:
a lane sending alone takes all the room the window has, and while several send, each takes at
most a datagram in its turn, in the order of their numbers. A link names the attachment it runs
over when its transport knows it: QUIC does for a peer at a scoped IPv6 link-local address, a
link secured over raw channels does not. A link also carries its preference, which
messaging-runtime hands `Core` with the link. QUIC takes it, as the link comes up, from a
table of preferences by interface name that messaging-node passes on (`interface_preference`
under `[link]` in meshd's file): it looks up the name of the attachment's interface by its
index then, and a link whose attachment is not known, or whose interface the table does not
list, has the default, 0. A link secured over raw channels always has 0. So the table
cannot rank a QUIC link to an IPv4, a global or a loopback address, nor a link over raw
channels; discovery still dials a peer such a link reaches over an attachment the table
ranks above 0. An attachment carries a preference too, in the beacon's `AttachmentUp`,
for that dial: the QUIC beacon looks it up in the same table through the same lookup by
interface name, and other beacons give 0. Each end reads its own table, so nothing about
preference crosses the wire.

## <a id="ddil"></a>The promises on DDIL links, and the two runs that check them

What each part promises on denied, disrupted, intermittent and limited links is a
row with an id (L2, N5, T8, ...), defined by its checker in
`coordination/coordination-node/tests/ddil/checkers.rs` and the tests that name it;
a row that is a bound has its number in `Bounds` there. Two runs check the rows. Both runs play the same
scenarios (`coordination/coordination-node/tests/ddil/`) and judge them with the same
checkers, which read only what an application saw, and both compare their verdicts
with `harness/ddil-expectations.txt`.

| Run | What plays a node | Where it runs |
|-----|-------------------|---------------|
| In-process | `start_on` over messaging-link-memory's shaped radio, paused time, one process | five cells in `cargo xtask check`; the whole matrix, three seeds, in `cargo xtask ddil`, which CI runs on pull requests and on main in four shares (`--partition K/4`, the job `ddil-cells`) and then the table of them all (`--table`, the job `ddil`) |
| Netns | the example `ddil_node`, one process per node in a Linux network namespace, real QUIC and discovery, a link a veth pair whose ends hold permanent neighbour entries for each other (no neighbour discovery), links shaped by netem and nftables | `cargo xtask ddil-netns`, which CI runs on pull requests in four shares that are each the whole verdict on their cells (`--partition K/4`, the job `ddil-netns`) |

The netns run plays each of its scenarios with the in-process player too and fails
when a verdict differs (V2). It alone exercises L7 (a path that loses packets), L8
(lost beacons) and N6 (a process's peak memory). coordination-node's driver takes
the inputs that are ready at once in an order fixed by its state, so a seed of the
in-process run gives one transcript.

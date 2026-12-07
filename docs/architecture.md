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
dev dependencies included, and through messaging-link-memory and messaging-testkit as
dev dependencies only (R-017, `cargo xtask arch-check`). The same holds for a crate
of the API layer, whose entries in `harness/arch.toml` also leave messaging-node out of
what it ships.

## Model crates (`model/`)

| Crate | Role | May depend on (workspace) |
|-------|------|---------------------------|
| model | The plain values of the messaging contract: `NodeId`, a node's assigned number, `Topic`, `Pattern`, `Subscriptions`, `MAX_PAYLOAD_LEN`, and what `next` returns: `Event`, `ChannelId`, `RequestId`, `ResponseToken`. What a node tells about itself: `LinkInfo`, `Route`, `LinkStateRecord` and `PeerCandidate`, with durations, never a time of day. The port `Messaging`, one messaging node as its owner sees it, with `NextEvent`, `Status`, `Counters`, `RequestError` and `RuntimeError`. Pure, no encoding, no async runtime | — |
| model-testkit | Test support every layer may take as a dev-dependency, and only so (`harness/arch.toml`): `contract`, the promises of the port `Messaging` as functions over nodes a test arranged; `Running`, which turns several nodes of the port in one test on tokio's clock; and `capture`, a `tracing` subscriber that keeps each span and event a test emits | model |

## Messaging crates (`messaging/`)

| Crate | Role | May depend on (workspace) |
|-------|------|---------------------------|
| messaging-wire | Frame encoding/decoding, `MeshId` and the encoding of a `MemberRecord`. Pure. | model |
| messaging-identity | Node keys, the `Issuer` that signs member records, and `Membership`, the members of one mesh, which checks what a member signs. Pure. | messaging-wire |
| messaging-proto | Protocol state machines. Sans-IO. | model, messaging-wire, messaging-identity |
| messaging-link | Link contract (traits/types) every transport implements; the plain values it shares with messaging-proto, `LinkSample`, `AttachmentId` and `Preference`, are model's | model |
| messaging-link-tls | TLS 1.3 for links: the config QUIC uses, and `Secured`, which turns any raw channel into an authenticated, encrypted link with lanes | messaging-link, messaging-identity |
| messaging-link-quinn | QUIC implementation of messaging-link | messaging-link, messaging-link-tls, messaging-wire, messaging-identity |
| messaging-link-memory | In-memory implementation of messaging-link for tests: raw channels and a beacon between nodes of one process, with a range table that can change while they run. No socket, no keys, no seed | messaging-link |
| messaging-runtime | Drives messaging-proto over any messaging-link: `LinkRuntime`, which implements model's `Messaging` over a link | model, messaging-proto, messaging-link, messaging-wire, messaging-identity |
| messaging-sim | Deterministic simulator driving messaging-proto directly | messaging-proto, messaging-wire, messaging-identity |
| messaging-node | The composition: builds a running node, a `Box<dyn Messaging>`, and picks concrete link(s); embeddable | model and all product crates of the messaging layer except messaging-sim |
| messaging-testkit | Test support every layer above model takes as a dev-dependency, and only so (`harness/arch.toml`, R-017): the mesh their tests share, `MESH`, its issuer's seed `ISSUER_SEED`, its `issuer` and `members`, the membership of the nodes whose seeds repeat one byte, each numbered by that byte | messaging-wire, messaging-identity |

```
model ← messaging-wire ← messaging-identity ← messaging-proto ← messaging-runtime ← messaging-node
                                                     ↑                  ↑                  ↑
                                               messaging-sim     messaging-link ← messaging-link-tls ← messaging-link-quinn
                                                                        ↑
                                                              messaging-link-memory   (tests: through start_with)
model ← messaging-proto (Counters), messaging-link (LinkSample, AttachmentId, Preference), messaging-runtime and messaging-node (the port Messaging)
```

## Coordination crates (`coordination/`)

| Crate | Role | May depend on (workspace) |
|-------|------|---------------------------|
| coordination-proto | Envelopes, their codec, the entity and task stores and the engine; the traits an application's types implement, protobuf messages derived with prost, and the body format, one protobuf message per body. Sans-IO | model |
| coordination-sim | Deterministic: one coordination-proto engine per node of a messaging-sim network | coordination-proto, messaging-sim, model |
| coordination-node | The composition: `start` builds a mesh node over QUIC and drives the engine over it, and `start_on` does the same on a `Box<dyn Messaging>`, such as the node the caller built with messaging-node; its one loop owns that node and calls it; its `CoordinationHandle` is the interface applications program against, and an application reads entities through its subscriptions (`subscribe`) and what the node holds below them through the reads of the port (`messaging_status`, `links`, `routes`, `link_state`, `peering`); besides the typed entry, a raw server (`serve_raw`) and a raw task client (`task_client_raw`) work over kinds and bytes for a caller that holds no type, such as meshd | model, coordination-proto, messaging-node; messaging-link-memory and messaging-testkit in tests |
| coordination-ddil | What both DDIL runs share (`publish = false`): the scenarios, the application a node runs, the player, the checkers, the report and the expectations. It plays nodes through coordination-node; the in-memory radio is a port its callers fill. Its own `ddil` test target plays the in-process run over messaging-link-memory, and its example `ddil_netns`, the netns harness and the node process in one program, plays the netns run | coordination-node, messaging-node; messaging-link-memory in tests and the example |

```
model           ← coordination-proto ← coordination-sim
                                     ← coordination-node
model           ← coordination-sim, coordination-node
messaging-sim   ← coordination-sim
messaging-node  ← coordination-node
messaging-link-memory, messaging-testkit ⇠ coordination-node   (dev dependencies only)
coordination-node, messaging-node ← coordination-ddil
messaging-link-memory ⇠ coordination-ddil   (dev dependency only: the ddil test and the example ddil_netns)
```

An application of the coordination layer depends on coordination-node only and starts
with one call, `coordination_node::start(&MeshConfig, QuicConfig)`, which takes
messaging-node's own two configs as `messaging_node::start` does. `MeshConfig` holds
who the node is in which mesh (key, the mesh's id, its issuer's public key and the
member records) and what tunes the protocol: the peering config (discovery's timing,
the neighbour limit, and the one backoff that paces every dial, static or discovered),
the protocol's timing and limits, and the runtime's; `QuicConfig` holds the listen
address, the static dials, discovery, the send window of a link, a `NonZeroU64`, and
the preference of each interface; each is at messaging-node's default unless changed.
`validate` on the peering and the protocol config says, without starting a node, what
`start` would refuse. Its own link an application builds with messaging-node and
passes to `start_on`. coordination-node re-exports from messaging-node and model only
the types its own signatures name, those of `MeshConfig` and `QuicConfig` among them,
`Issuer`, which signs a record, and `public_key`, which turns a seed into the public
key a record holds; `generate_seed` gives a fresh seed. An application in another
language runs meshd instead (API crates, below).

A node's `NodeId` is the number the issuer of its mesh gave it in a member record, a
`u16`, in every layer and on the wire; its Ed25519 key proves only that it owns that
number. A node holds the records of its mesh in a `Membership`: it
takes a link, an LSA, a Publish or an announcement only from a key or a node a
record holds, and every signature it makes or checks covers the mesh's id.

coordination-node reads its own clock and OS randomness in `src/sys.rs`, as messaging-runtime
does in its own, for the task ids and for `generate_seed`, which is where meshd's
`keygen` gets its seed; no other coordination file does (R-001, R-002), but the netns harness's
`coordination/coordination-ddil/examples/ddil_netns/link_layer.rs`, which reads the wall time to stamp a diagnostic file.

## API crates (`api/`)

| Crate | Role | May depend on (workspace) |
|-------|------|---------------------------|
| api-grpc | The contract of meshd: `proto/mesh/v1/mesh.proto` (package `mesh.v1`) and, made from it when the crate is built by protox, a protobuf compiler written in Rust, so no build needs `protoc`, the tonic client and server stubs and the encoded descriptor set (`FILE_DESCRIPTOR_SET`). No logic | — |
| meshd | The daemon: a library, `MeshService`, that implements `mesh.v1.Mesh` over a `CoordinationHandle` and the tap of its log and `serve`s it on a Unix domain socket, and the binary `meshd`, which starts one node with `coordination_node::start` from its command line and its configuration file and serves it, makes a seed file, and prints what a running meshd holds and its log | api-grpc, coordination-node; messaging-node, messaging-link-memory and messaging-testkit in tests |

```
api-grpc ← meshd → coordination-node
messaging-node, messaging-link-memory, messaging-testkit ⇠ meshd   (dev dependencies only)
```

One meshd is one node: one key, one `NodeId`, and the runner it polls itself. It is
told what `MeshConfig` and `QuicConfig` hold, their tuning included, and the socket
path, on its command line, in the TOML file `--config` names, or both: a flag wins
over the file, the file over the defaults, and `--member`, `--members-file` and `--dial` add to the file's
lists. A key the file may not hold is an error, and
`api/meshd/examples/meshd.toml` holds every key at its default. `meshd check-config`
reads what `run` would, checks the member records as `run` does at startup (the
issuer's signature, the mesh, conflicting records, a key of two nodes), says which
number they give the node and whether `run` would take the rest, without starting a node;
`meshd keygen` writes a fresh seed in a file of mode 0600 that must not exist, and
prints its public key; `meshd public-key` prints the public key of a seed, and
`meshd issue` signs a member record and keeps it in a ledger, which refuses a number
for a second key and a key for a second number; `meshd status`, `links`,
`routes`, `lsdb` and `peers` call `GetStatus`, `ListLinks`, `ListRoutes`,
`GetLinkState` and `ListPeerCandidates` on a running meshd's socket, each within
one bound of 5 s, and print the answer as text for a person or, with `--json`,
as one JSON value for a program, and `meshd dump` prints the five in one JSON
object; the JSON names each field as mesh.proto does, from the descriptor set of
api-grpc, gives an enum by the name of its value and a uint64 as a plain number,
and holds an absent optional, message or member of a oneof as null. `meshd logs`
calls `WatchLog` and prints each event as it comes, as text or as one such JSON value a
line, until `--for` has passed or it is interrupted. `meshd run`
warns when others than its owner can read its seed file. Who may open the socket may use the node; there is no TCP
listener. meshd holds no type: a request names a type by its protobuf full name,
meshd hashes it into the kind, and a reading call fills in the name of each record
whose kind is one the client declared. It maps each call to the raw interface of
coordination-node (`publish_entity_raw`, `entities_raw`, `subscribe`,
`task_client_raw`, `cancel_task`, `serve_raw`) and never decodes a body. `GetStatus`
is `messaging_status` and `counters` as they are: the nodes adjacent, reachable,
known and discovered, each count of what the two layers dropped, timed out or
sent again since the node started, and the digest of the LSDB's versions.
`ListLinks`, `ListRoutes`, `GetLinkState` and `ListPeerCandidates` are `links`,
`routes`, `link_state` and `peering` as they are, each elapsed time in milliseconds
but a link's round trip, in microseconds. `WatchLog` is not the node's: it reads the
tap of meshd's subscriber, which `serve` is handed. Its streams
are built inside each call; nothing is spawned. A client in another language is
generated from mesh.proto by that language's own tools; the repository ships the
contract, not the clients. meshd is the one product crate that installs a tracing
subscriber (R-019): `meshd run` logs on stderr what it and the
crates below it emit, filtered by `--log-filter`, else `RUST_LOG`, else the file's
`filter` under `[log]`, else `info`, as text or, with `--log-format json`, one JSON
object a line. Beside that layer, with a filter of its own, sits the tap: it keeps
the last 1024 events at INFO and above, and each `WatchLog` stream adds its own
filter while it is open and takes it away when it ends, rebuilding tracing's interest
in each callsite both times, so that with no stream open nothing below INFO is
evaluated, and a client slower than the node is told how many events it missed
rather than slowing it. The tap takes no event or span of the gRPC stack that
carries the streams, h2, hyper, hyper_util, tonic and tower, so that no stream
watches its own transport, each frame of which would be an event the stream sends
as another frame: it keeps none of them, a bare level in a filter means every other
target, their callsites stay disabled for it, and a filter that names one is
refused. The node holds no log level of its own. Its library, the
service, installs nothing.

## <a id="releases"></a>Releases and deployment

`packaging/` holds what runs meshd on a Linux device: the systemd unit, the sysusers
file of the user `meshd`, and the sample configuration. `cargo xtask dist` packs a
release build of meshd with them, mesh.proto and the sample configurations into an
archive. `cargo xtask deb` packs the same build as the Debian package
`meshd_<version>-<revision>_<amd64|arm64>.deb`. The package installs meshd in
`/usr/bin`, the unit with its binary path rewritten to `/usr/bin/meshd`, the sysusers
file, and the rest under `/usr/share/doc/meshd`. It ships no `/etc/meshd/meshd.toml`,
and its maintainer scripts never enable, start or restart meshd, an upgrade
included. `release.yml` builds both for x86_64 and aarch64 Linux on Ubuntu 22.04,
installs the package there, and attaches both, with the Python client, to a draft
release of the tag.

`deploy/ansible/apply.yml` deploys the package to the devices of a site over SSH,
and a second run updates them. Each device makes its own seed. The issuer's seed and
ledger stay on the controller, which issues each device's member record with
`meshd issue`. Each device gets an `/etc/meshd/meshd.toml` that holds every record of
the ledger and the other devices to dial, and `meshd check-config` accepts it before
it replaces the old one. The devices are updated one at a time. meshd restarts only
when it is not active, runs a binary dpkg replaced, or started before its
configuration was written. A device that does not come up is rolled back, and the
run stops. `deploy/test/e2e.sh` checks the package and the playbook on two systemd
containers; `.github/workflows/deploy.yml` runs it.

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
Its owner reads what the node holds, each read paid for only when asked: `status`, the
counts and the digest of the LSDB's versions, and `links`, `routes`, `link_state` and
`peering`, the values `Core` gives, to which `LinkRuntime` adds, on each link, the frames
and bytes its writers hold and have not written yet, and what its transport measures on
it at that moment (`LinkSender::sample`), none from a transport that measures nothing.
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
when the link ended. `Core` also answers reads that change nothing, in model's plain values:
its links, each with what waits for it (`links`), its routes (`routes`), its LSDB
(`link_state`) and a digest of the versions the LSDB holds, the same on every node that
holds the same versions (`link_state_digest`), and the peers it means to link to, each
with what holds its dial back (`peering`). What says why a dial is held back is what
decides whether to dial.

What is true of a link is held once, in the ledger `Links` that `Node` owns: its peer,
the attachment it runs over, how it came up (accepted, or dialed for a static address or
for a discovered peer, which says which end dialed it) and when, its Hello state
(unheard, one-way or two-way), when it last heard the peer, and when it became adjacent,
the first time it is two-way once a frame it carried has been handled. A link enters the ledger when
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
without its proc macros, and so does meshd. Each names one target in every event and span it emits, its
own name with underscores, by the constant `TARGET` of its root, never the path of a
module, so a filter such as `messaging_runtime=debug` matches the same events wherever
a module goes. The subscriber stamps
and times what they emit; no crate reads a clock for it. No product crate installs a
subscriber or an exporter (R-019): the application chooses one, and tests may install
one through a dev dependency. The one exemption is meshd, an application itself,
which installs a subscriber of two layers, each with a filter of its own: a `fmt` layer
on stderr, and the tap behind `WatchLog` (`api/meshd/src/tap.rs`), which keeps the last
1024 events at INFO and above and hands each open stream what its filter matches.
The worked example is the node process,
`coordination/coordination-ddil/examples/ddil_netns/trace.rs`, which writes one line
an event on stderr.

What they emit is the table below, a row for each target, kind, name and level; the
name of an event is its message. A row lists every field its calls record, and a call
leaves out one it has no value for. A subscriber shows an event with the spans it is
inside, so `link up` names its link and its peer through its `link` span. `cargo xtask
events`, a step of `cargo xtask lint`, reads the table and every `tracing` call in the
crates of the model, messaging, coordination and API layers, and fails when a call names
another target than `TARGET` or none, when a call has no row or carries other fields
than its row lists, and when a row has no call (R-022).

| Target | Kind | Name | Level | Fields | Meaning |
|--------|------|------|-------|--------|---------|
| `coordination_node` | span | `coordination` | INFO | `node` | Holds everything a coordination node emits; `node` is its id |
| `coordination_node` | span | `task` | INFO | `assignee`, `author`, `kind`, `owner`, `task` | One task, on its author and on its owner, open until the task ends there; the requests made for it are its children |
| `coordination_node` | span | `turn` | TRACE | `input` | One turn of the node's loop, on `input`: `command`, `dropped`, `mesh` or `timer` |
| `coordination_node` | event | `answer dropped` | WARN | `purpose`, `reason`, `task` | An answer to a task request was dropped: `not-waiting` (no request waits for it) or `not-an-answer` |
| `coordination_node` | event | `cancel dropped` | WARN | `reason`, `src`, `task` | A cancel from `src` was dropped: `invalid`, `other-author` or `other-owner` |
| `coordination_node` | event | `create dropped` | WARN | `reason`, `src`, `task` | A create from `src` was dropped: `invalid`, `other-author` or `not-published` |
| `coordination_node` | event | `entity applied` | DEBUG | `entity`, `len`, `live`, `origin`, `version` | An entity another node owns changed here |
| `coordination_node` | event | `entity body undecodable` | WARN | `entity`, `origin` | A typed subscription could not decode the entity's body as its type |
| `coordination_node` | event | `entity dropped` | WARN | `entity`, `held_version`, `origin`, `reason`, `version` | An entity was dropped: `not-newer` than `held_version`, `owned-elsewhere`, or `unsubscribed`, no subscription holding it |
| `coordination_node` | event | `entity expired` | DEBUG | `entity`, `origin` | An entity reached its expiry without a newer version and left the store |
| `coordination_node` | event | `entity published` | DEBUG | `entity`, `len`, `live`, `origin`, `version` | An entity this node owns changed |
| `coordination_node` | event | `message dropped` | WARN | `class`, `origin`, `reason`, `src` | A publish of `origin`, or a request or notification of `src`, that did not decode as an envelope: `undecodable` |
| `coordination_node` | event | `status dropped` | WARN | `reason`, `src`, `task` | A task's status was dropped: `not-owner`, `unknown-task`, `inconsistent`, `behind` or `after-done` |
| `coordination_node` | event | `task cancel requested` | INFO | — | The task's cancel was requested |
| `coordination_node` | event | `task detail changed` | DEBUG | `len` | The task changed in its detail only |
| `coordination_node` | event | `task found` | INFO | — | A task that was lost is followed again |
| `coordination_node` | event | `task lost` | WARN | — | Its author can no longer follow the task: its owner restarted, does not know it, or stayed silent past its grace |
| `coordination_node` | event | `task offered` | INFO | `len` | A task became pending on its owner, which offers it to the application to run; `len` is its spec's |
| `coordination_node` | event | `task request made` | DEBUG | `purpose`, `request`, `src` | The node sent a request for the task: `create`, `cancel` or `done`; `src` and `request` find it in messaging_runtime |
| `coordination_node` | event | `task request refused` | WARN | `error`, `purpose` | The messaging node refused a request for the task, which then counts as timed out |
| `coordination_node` | event | `task state changed` | INFO | `cause`, `len`, `outcome`, `state` | The task's state changed: `pending`, `running` or `done`, a done one with its `outcome` and a failed one with its `cause` |
| `meshd` | event | `meshd is serving` | INFO | `discover`, `listen`, `node_id`, `socket` | meshd started its node and serves it: `node_id` is its id, `listen` the QUIC address it listens on, `socket` the socket of gRPC, `discover` whether discovery is on |
| `meshd` | event | `meshd is stopping` | INFO | `reason` | meshd stops: `reason` is the signal it caught, `SIGINT` or `SIGTERM`, or that the node or the gRPC server stopped |
| `meshd` | event | `meshd is stopping` | ERROR | `failure` | meshd stops because the node or the gRPC server failed; `failure` says what failed |
| `meshd` | event | `others than its owner can read the node's key` | WARN | `mode`, `seed_file` | The seed file `seed_file` has the mode `mode`, which lets others than its owner read it; the node starts anyway |
| `meshd` | event | `stream closed` | DEBUG | `call`, `on` | A stream of the call `call` (`Subscribe`, `RunTask`, `Serve` or `WatchLog`) ended, for any reason, its client gone included; `on` is what it was opened on: the pattern, the assignee, the entity or the filter |
| `meshd` | event | `stream opened` | DEBUG | `call`, `on` | A client opened a stream of the call `call` on `on` |
| `messaging_link_quinn` | event | `beacon cannot join the multicast group` | WARN | `error`, `interface` | The beacon could not join its IPv6 multicast group on the interface of index `interface`, and skips it until a rescan |
| `messaging_runtime` | span | `dial` | INFO | `peer`, `source` | One dial: `source` is `static` or `discovered`; `peer` is the peer it names, or the node a static address reached |
| `messaging_runtime` | span | `link` | INFO | `link`, `peer`, `preference`, `reason`, `source` | One link from up to down: `source` is `accepted`, `static` or `discovered`; `preference` is its attachment's; `reason` is why it went down |
| `messaging_runtime` | span | `node` | INFO | `node`, `run` | Holds everything a messaging node emits; `node` is its id and `run` its run |
| `messaging_runtime` | span | `request` | INFO | `channel`, `dst`, `request`, `src` | One request the node made, from the call until `next` returns its answer or timeout or it is abandoned; a child of the caller's span, else of the node's |
| `messaging_runtime` | span | `turn` | TRACE | `input` | One turn of the node's loop, on `input`: `up`, `dial-failed`, `beacon`, `received`, `sent`, `down` or `timer` |
| `messaging_runtime` | event | `accept failed` | WARN | `error`, `reason` | The transport failed to accept a link; the node keeps accepting |
| `messaging_runtime` | event | `beacon receive failed` | WARN | `error`, `reason` | Receiving from the beacon failed |
| `messaging_runtime` | event | `beacon rescan failed` | WARN | `error`, `reason` | Rescanning the attachments failed; the next rescan is `interface_poll_ms` later |
| `messaging_runtime` | event | `beacon send failed` | WARN | `attachment`, `error`, `reason` | Sending an announcement on the attachment failed |
| `messaging_runtime` | event | `channel peer restarted` | INFO | `channel`, `origin` | The peer of an open channel restarted |
| `messaging_runtime` | event | `dial failed` | WARN | `error`, `reason` | A dial failed: `no-address`, none to dial, or the link's error, such as `transport` or `untrusted` |
| `messaging_runtime` | event | `frame dropped` | WARN | `reason` | A frame the link carried did not decode: `malformed` |
| `messaging_runtime` | event | `frame queued` | TRACE | `len` | A frame was handed to a writer of the link |
| `messaging_runtime` | event | `frame received` | TRACE | `len` | The link carried a frame in |
| `messaging_runtime` | event | `frames handed to the link unsent at link end` | WARN | `frames` | The link's writers held frames they had not written when it ended |
| `messaging_runtime` | event | `frames unsent at link end` | DEBUG | `frames` | Frames waited for the peer when its last link ended, none a request, response or notification |
| `messaging_runtime` | event | `frames unsent at link end` | WARN | `frames`, `notifications`, `requests`, `responses` | Frames waited for the peer when its last link ended, the requests, responses and notifications among them counted |
| `messaging_runtime` | event | `link down` | INFO | `error`, `reason` | A link ended: `dead`, `replaced`, `writer-gone`, `stopped` or the link's error, such as `closed` or `transport`, with its text |
| `messaging_runtime` | event | `link down` | WARN | `error`, `reason` | A link ended because what waited for its peer passed its limit: `full-queue` |
| `messaging_runtime` | event | `link refused` | WARN | `peer`, `reason`, `source` | A link that came up was refused: `untrusted`, its key in no member record, or `neighbour-limit` |
| `messaging_runtime` | event | `link up` | INFO | — | A link came up and was admitted |
| `messaging_runtime` | event | `lsa dropped` | DEBUG | `origin`, `peer`, `reason`, `seq` | An LSA waiting for `peer` was replaced by a newer one: `replaced` |
| `messaging_runtime` | event | `lsa dropped` | WARN | `origin`, `peer`, `reason`, `seq` | An LSA waiting for `peer` expired before it was sent: `expired` |
| `messaging_runtime` | event | `lsa request answered` | DEBUG | `held_seq`, `origin`, `seq` | The node answered a request for the LSA of `origin` newer than `held_seq` with the one at `seq` |
| `messaging_runtime` | event | `lsa request dropped` | DEBUG | `held_seq`, `origin`, `reason` | The node dropped a request for an LSA: `untrusted`, `no-route`, `no-ttl`, `not-newer` or `pending` |
| `messaging_runtime` | event | `lsa request forwarded` | DEBUG | `held_seq`, `origin`, `to` | The node passed a request for the LSA of `origin` on toward it, on link `to` |
| `messaging_runtime` | event | `lsa requested` | DEBUG | `held_seq`, `origin` | The node asked the peer of the link for the LSA of `origin` newer than `held_seq` |
| `messaging_runtime` | event | `message dropped` | DEBUG | `class`, `dst`, `peer`, `reason`, `request`, `src` | A request the node relays, or a response, waiting for `peer` was dropped unsent: `replaced`, `expired` or `ended` |
| `messaging_runtime` | event | `message dropped` | WARN | `channel`, `class`, `dst`, `number`, `reason`, `request`, `src`, `stamp_run` | A request, response or notification was dropped: `no-route`, `no-ttl`, `untrusted`, `unmatched`, `unopened`, `old-run` (stamped `stamp_run`) or `stale` (`number` came before); a response names its request's `src` and `dst` |
| `messaging_runtime` | event | `message relayed` | DEBUG | `channel`, `class`, `dst`, `link`, `request`, `src` | The node relayed a request, response or notification toward `dst` on `link` |
| `messaging_runtime` | event | `node reachable` | INFO | `origin` | A node became reachable |
| `messaging_runtime` | event | `node restarted` | INFO | `origin` | A node came back in a new run |
| `messaging_runtime` | event | `node unreachable` | INFO | `origin` | A node stopped being reachable |
| `messaging_runtime` | event | `notification received` | DEBUG | `channel`, `len`, `src` | `next` returned a notification from `src`, the sender it claims |
| `messaging_runtime` | event | `notification sent` | DEBUG | `channel`, `dst`, `len` | The owner sent a notification |
| `messaging_runtime` | event | `pattern subscribed` | INFO | `pattern` | The owner subscribed to a pattern it did not hold |
| `messaging_runtime` | event | `pattern unsubscribed` | INFO | `pattern` | The owner dropped a pattern it held |
| `messaging_runtime` | event | `publish dropped` | DEBUG | `origin`, `peer`, `reason`, `seq` | A publish waiting for `peer` was dropped: `replaced` by a newer one, or `not-newer` |
| `messaging_runtime` | event | `publish dropped` | WARN | `origin`, `peer`, `reason`, `seq` | A publish waiting for `peer` was dropped at the byte limit: `full-queue` |
| `messaging_runtime` | event | `publish handed over` | DEBUG | `len`, `origin`, `topic` | `next` returned a publish of `origin` on `topic` |
| `messaging_runtime` | event | `publish sent` | DEBUG | `len`, `origin`, `seq`, `topic` | The owner published on a topic some node subscribes to |
| `messaging_runtime` | event | `publish without subscriber` | DEBUG | `len`, `topic` | The owner published on a topic no node subscribes to, so nothing was sent |
| `messaging_runtime` | event | `request abandoned` | DEBUG | — | The owner abandoned the request |
| `messaging_runtime` | event | `request answered` | DEBUG | `len` | `next` returned the request's answer |
| `messaging_runtime` | event | `request copy dropped` | DEBUG | `peer`, `reason` | A copy of the node's own request waiting for `peer` was dropped unsent: `replaced`, `expired` or `ended` |
| `messaging_runtime` | event | `request made` | DEBUG | `len` | The owner made the request |
| `messaging_runtime` | event | `request received` | DEBUG | `channel`, `len`, `request`, `src` | `next` returned a request from `src`, the sender it claims |
| `messaging_runtime` | event | `request sent again` | DEBUG | `dst`, `link`, `request`, `src` | The request went out again, on `link` |
| `messaging_runtime` | event | `request timed out` | WARN | `reason` | `next` returned the request's timeout: `deadline`, or `make-room`, ended to make room for another |
| `messaging_runtime` | event | `response sent` | DEBUG | `channel`, `len`, `request`, `src` | The owner answered the request of `src` |
| `messaging_runtime` | event | `the node cannot go on` | ERROR | `error` | The node stopped, its event queue closed or a task it supervises panicked; `next` returns the error |

## <a id="links"></a>Links are swappable

A *link* is a point-to-point connection between two neighbouring nodes. QUIC (quinn)
is the first implementation; others (raw UDP, radio, serial, in-memory) must be addable
without touching messaging-proto or messaging-runtime.

- messaging-link defines the contract and knows no transport (R-012 forbids quinn/rustls/socket2 there); its one workspace dependency is model.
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
Its sender also samples, when asked, what the transport measures on the link
(`LinkSender::sample`): the round-trip time, the packets sent and lost, the congestion
window and the largest datagram. QUIC gives quinn's; a link secured over raw channels gives
none, as a raw channel gives none.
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
`coordination/coordination-ddil/src/checkers.rs` and the tests that name it;
a row that is a bound has its number in `Bounds` there. Two runs check the rows. Both runs play the same
scenarios (`coordination/coordination-ddil/src/scenarios.rs`) and judge them with the same
checkers, which read only what an application saw, and both compare their verdicts
with `harness/ddil-expectations.txt`.

| Run | What plays a node | Where it runs |
|-----|-------------------|---------------|
| In-process | `start_on` over messaging-link-memory's shaped radio, paused time, one process | five cells in `cargo xtask check`; the whole matrix, three seeds, in `cargo xtask ddil`, which CI runs on pull requests and on main (the job `ddil`) |
| Netns | the example `ddil_netns`, one process per node in a Linux network namespace, real QUIC and discovery, a link a veth pair whose ends hold permanent neighbour entries for each other (no neighbour discovery), links shaped by netem and nftables | `cargo xtask ddil-netns`, which CI runs on pull requests in four shares that are each the whole verdict on their cells (`--partition K/4`, the job `ddil-netns`) |

The netns run plays each of its scenarios with the in-process player too and fails
when a verdict differs (V2). It alone exercises L7 (a path that loses packets), L8
(lost beacons) and N6 (a process's peak memory). coordination-node's driver takes
the inputs that are ready at once in an order fixed by its state, so a seed of the
in-process run gives one transcript.

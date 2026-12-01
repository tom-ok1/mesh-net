# Architecture

Crate boundaries. The protocol and MVP scope are decided in docs/adr/0003, the link
contract in docs/adr/0002, the layers in docs/adr/0010, the coordination layer in
docs/adr/0011, the messaging contract and the coordination layer's name in docs/adr/0012,
publishing to subscribers in docs/adr/0013, how coordination starts and the in-memory
link in docs/adr/0015, the messaging layer's name in docs/adr/0016, who owns a
messaging node in docs/adr/0017, the model layer and its port in docs/adr/0022, and the
API layer, protobuf bodies and the one binary the repository ships, meshd, in
docs/adr/0027 (which amends docs/adr/0018), and meshd's configuration file, key
generation and status in docs/adr/0045. Crate names and boundaries are enforced by `harness/arch.toml`.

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
| model | The plain values of the messaging contract: `NodeId`, a node's assigned number (ADR 0044), `Topic`, `Pattern`, `Subscriptions`, `MAX_PAYLOAD_LEN`, and what `next` returns: `Event`, `ChannelId`, `RequestId`, `ResponseToken` (ADR 0012, ADR 0013, ADR 0021). The port `Messaging`, one messaging node as its owner sees it, with `NextEvent`, `Status`, `Counters`, `RequestError` and `RuntimeError` (ADR 0017, ADR 0022). Pure, no encoding, no async runtime | — |

## Messaging crates (`messaging/`)

| Crate | Role | May depend on (workspace) |
|-------|------|---------------------------|
| messaging-wire | Frame encoding/decoding, `MeshId` and the encoding of a `MemberRecord` (ADR 0044). Pure. | model |
| messaging-identity | Node keys, the `Issuer` that signs member records, and `Membership`, the members of one mesh, which checks what a member signs (ADR 0044). Pure. | messaging-wire |
| messaging-proto | Protocol state machines. Sans-IO. | model, messaging-wire, messaging-identity |
| messaging-link | Link contract (traits/types) every transport implements, and `Bearer`, one means of reaching peers as a trait object, with its `LinkProfile` and the adapter `TransportBearer` (ADR 0048) | — |
| messaging-link-tls | TLS 1.3 for links: the config QUIC uses, and `Secured`, which turns any raw channel into an authenticated, encrypted link (ADR 0009) | messaging-link, messaging-identity |
| messaging-link-quinn | QUIC implementation of messaging-link | messaging-link, messaging-link-tls, messaging-wire, messaging-identity |
| messaging-link-memory | In-memory implementation of messaging-link for tests: raw channels and a beacon between nodes of one process, with a range table that can change while they run. No socket, no keys, no seed (ADR 0015) | messaging-link |
| messaging-runtime | Drives messaging-proto over any messaging-link: `LinkRuntime`, which implements model's `Messaging` over a set of bearers, each a `BearerId` (ADR 0017, ADR 0022, ADR 0048) | model, messaging-proto, messaging-link, messaging-wire, messaging-identity |
| messaging-sim | Deterministic simulator driving messaging-proto directly | messaging-proto, messaging-wire, messaging-identity |
| messaging-node | The composition: builds a running node, a `Box<dyn Messaging>`, and picks concrete link(s); embeddable (ADR 0005) | model and all product crates of the messaging layer except messaging-sim |

```
model ← messaging-wire ← messaging-identity ← messaging-proto ← messaging-runtime ← messaging-node
                                                     ↑                  ↑                  ↑
                                               messaging-sim     messaging-link ← messaging-link-tls ← messaging-link-quinn
                                                                        ↑
                                                              messaging-link-memory   (tests: through start_with and Builder)
model ← messaging-proto (Counters), messaging-runtime and messaging-node (the port Messaging)
```

## Coordination crates (`coordination/`)

| Crate | Role | May depend on (workspace) |
|-------|------|---------------------------|
| coordination-proto | Envelopes, their codec, the entity and task stores and the engine; the traits an application's types implement, protobuf messages derived with prost, and the body format, one protobuf message per body (docs/adr/0027). Sans-IO | model |
| coordination-sim | Deterministic: one coordination-proto engine per node of a messaging-sim network | coordination-proto, messaging-sim, model |
| coordination-node | The composition: `start(Config)` builds a mesh node over QUIC and drives the engine over it, and `start_on` does the same on a `Box<dyn Messaging>`, such as the node the caller built with messaging-node (docs/adr/0015, docs/adr/0022); its one loop owns that node and calls it (docs/adr/0017); its `CoordinationHandle` is the interface applications program against, and an application reads entities through its subscriptions (`subscribe`, docs/adr/0013); besides the typed entry, a raw server (`serve_raw`) and a raw task client (`task_client_raw`) work over kinds and bytes for a caller that holds no type, such as meshd (docs/adr/0027) | model, coordination-proto, messaging-node; messaging-link-memory in tests |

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
one: discovery's timing and the neighbour limit, the protocol's timing and limits,
when a static address is dialed again, and the send window of a link, each at
messaging-node's default unless changed (docs/adr/0045). `Tuning::validate` says,
without starting a node, what `start` would refuse. Its own link an application
builds with messaging-node and passes to `start_on`. coordination-node re-exports
from messaging-node and model only the types its own signatures name, those of
`Tuning` among them, `Issuer`, which signs a record, and `public_key`, which turns a
seed into the public key a record holds; `generate_seed` gives a fresh seed. An
application in another language runs meshd instead (API crates, below).

A node's `NodeId` is the number the issuer of its mesh gave it in a member record, a
`u16`, in every layer and on the wire; its Ed25519 key proves only that it owns that
number (docs/adr/0044). A node holds the records of its mesh in a `Membership`: it
takes a link, an LSA, a Publish or an announcement only from a key or a node a
record holds, and every signature it makes or checks covers the mesh's id.

coordination-node reads its own clock and OS randomness in `src/sys.rs`, as messaging-runtime
does in its own, for the task ids and for `generate_seed`, which is where meshd's
`keygen` gets its seed (docs/adr/0045); no other coordination file does (R-001, R-002), but the netns harness's
`examples/ddil_process/link_layer.rs`, which reads the wall time to stamp a diagnostic file.

## API crates (`api/`)

| Crate | Role | May depend on (workspace) |
|-------|------|---------------------------|
| api-grpc | The contract of meshd: `proto/mesh/v1/mesh.proto` (package `mesh.v1`) and the tonic client and server stubs generated from it when the crate is built, by protox, a protobuf compiler written in Rust, so no build needs `protoc`. No logic (docs/adr/0027) | — |
| meshd | The daemon: a library, `MeshService`, that implements `mesh.v1.Mesh` over a `CoordinationHandle` and `serve`s it on a Unix domain socket, and the binary `meshd`, which starts one node with `coordination_node::start` from its command line and its configuration file and serves it, makes a seed file, and prints the status of a running meshd (docs/adr/0027, docs/adr/0045) | api-grpc, coordination-node; messaging-node and messaging-link-memory in tests |

```
api-grpc ← meshd → coordination-node
messaging-node, messaging-link-memory ⇠ meshd   (dev dependencies only)
```

One meshd is one node: one key, one `NodeId`, and the runner it polls itself. It is
told what `Config` holds, its tuning included, and the socket path, on its command
line, in the TOML file `--config` names, or both: a flag wins over the file, the file
over the defaults, and `--member`, `--members-file` and `--dial` add to the file's
lists (docs/adr/0045). A key the file may not hold is an error, and
`api/meshd/examples/meshd.toml` holds every key at its default. `meshd check-config`
reads what `run` would, says which number the records give the node and whether
`run` would take the rest, without starting a node and without checking a signature;
`meshd keygen` writes a fresh seed in a file of mode 0600 that must not exist, and
prints its public key; `meshd public-key` prints the public key of a seed, and
`meshd issue` signs a member record and keeps it in a ledger, which refuses a number
for a second key and a key for a second number (docs/adr/0044); `meshd status`
calls `GetStatus` on a running meshd's socket and prints the answer. `meshd run`
warns when others than its owner can read its seed file. Who may open the socket may use the node; there is no TCP
listener. meshd holds no type: a request names a type by its protobuf full name,
meshd hashes it into the kind, and a reading call fills in the name of each record
whose kind is one the client declared. It maps each call to the raw interface of
coordination-node (`publish_entity_raw`, `entities_raw`, `subscribe`,
`task_client_raw`, `cancel_task`, `serve_raw`) and never decodes a body. `GetStatus`
is `messaging_status` and `counters` as they are: the nodes adjacent, reachable,
known and discovered, the cost of each adjacency and the route to each reachable
node with its cost (docs/adr/0048), and each count of what the two layers dropped, timed out or
sent again since the node started (docs/adr/0045). Its streams
are built inside each call; nothing is spawned. A client in another language is
generated from mesh.proto by that language's own tools; the repository ships the
contract, not the clients. meshd is the one product crate that installs a tracing
subscriber (R-019, docs/adr/0029): `meshd run` logs on stderr what it and the
crates below it emit, filtered by `--log-filter`, else `RUST_LOG`, else the file's
`filter` under `[log]`, else `info`, as text or, with `--log-format json`, one JSON
object a line. Its library, the
service, installs nothing.

## The messaging contract

Embedders program against model's port `Messaging`, which messaging-node re-exports
with the values it names (`Event`, `Topic`, `Pattern`, `Status`): `subscribe` and
`unsubscribe` to exact or prefix patterns, and `publish` on a topic to the nodes that
subscribe to it, along a delivery tree every node computes from its LSDB, over paths
of least cost (docs/adr/0013, docs/adr/0048). A node also sends requests, which it retries until they are answered,
reach their deadline or are given up (`abandon`, docs/adr/0026), notifications and
responses, and orders what arrives on the channels it opened (`request`, `notify`,
`respond`, `open_channel`, `close_channel`, docs/adr/0021). They embed messaging-node in their own process. Whoever uses a node
owns it, a `Box<dyn Messaging>`: the requests return at once, and the node runs while
its owner awaits `next`, which returns the next `Event` (docs/adr/0021). There is no
handle to clone and no queue between the node and its owner; an embedder that sends
from several tasks puts its own channel in front (docs/adr/0017).
An event says how what it carries arrived and how far its node can be trusted: a
notification names the sender it claims, a publish its verified origin and topic
(docs/adr/0012). The same values, without any frame, and the port are model, which
every layer may name; a crate above the messaging layer names no other messaging
crate but messaging-node and messaging-sim.

messaging-runtime's `LinkRuntime` is the one implementation of `Messaging`.
coordination-node's `start_on` takes any `Box<dyn Messaging>`, so the promises
docs/adr/0019 states for a node and for the delivery of a publish bind every
implementation; nothing but the tests of `LinkRuntime` checks them (docs/adr/0022).

## <a id="sans-io"></a>Sans-IO

messaging-proto contains state machines only. Everything nondeterministic enters as an input
and leaves as an output:

- inputs: received frames, link up/down events, timer expiries, the current time, random values
- outputs: frames to send, timers to arm, payloads to deliver, links to open/close,
  and a diagnostic for each message dropped (docs/adr/0024), including each frame the
  schedule of a peer replaces, drops or leaves unsent (docs/adr/0026)

This is what makes deterministic simulation (messaging-sim) and model checking possible.
Enforced at three levels: dependencies (R-011, arch-check), std APIs named in pure crates
(R-016, ast-grep), and forbidden calls anywhere outside sanctioned sites (R-001..R-005, clippy).

## <a id="tracing"></a>Tracing

Each node traces itself, and the ids the protocol carries join the traces of several
nodes (docs/adr/0024). The pure crates of R-016 and the link contract messaging-link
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
which installs a `fmt` subscriber on stderr (docs/adr/0029). The worked example is the node process of docs/adr/0023,
`coordination/coordination-node/examples/ddil_process/trace.rs`, which writes one line
an event on stderr.

## <a id="links"></a>Links are swappable

A *link* is a point-to-point connection between two neighbouring nodes. QUIC (quinn)
is the first implementation; others (raw UDP, radio, serial, in-memory) must be addable
without touching messaging-proto or messaging-runtime.

- messaging-link defines the contract and knows no transport (R-012 forbids quinn/rustls/socket2 there).
- messaging-runtime holds a set of `Bearer` trait objects, a `BTreeMap<BearerId, Arc<dyn Bearer>>`,
  has no type parameter and may not depend on any concrete link (R-012). A bearer is a
  transport, its beacon, the static addresses it keeps a link to and a `LinkProfile` (a
  cost, a Hello interval, a dead interval); `TransportBearer` makes one of a `Transport`
  and a `Beacon`, and the transport's typed address stays inside it (docs/adr/0048).
  The runtime checks each profile when a bearer is added and passes it, as
  messaging-proto's `LinkProfile`, with every link of the bearer to `Node::link_up`.
- Links to one peer, over one bearer or several, are one adjacency of messaging-proto
  (L12, docs/adr/0048). The adjacency holds what waits for the peer (the schedule of
  docs/adr/0026); a link keeps only whether it is alive, by the Hello and dead intervals
  of its own profile, and the Hello it owes. Of the two-way links the one with the least
  (cost, `LinkId`) is the active one, derived each time and never stored: it alone takes
  from the adjacency's queue in `poll_transmit`, and every other link carries Hellos only.
  The LSDB is sent and an LSA flooded once per adjacency. When the active link ends,
  the next takes over the queue, and an LSA is originated only if the adjacency's cost
  changed; when the last link ends, what waited is counted. What a node sends a peer is read there in the order sent across a
  change of the active link: the sender ends the use of the old link with a Handoff on it
  and starts the new one with a Takeover that names it, and the receiver holds what
  follows the Takeover until it has read that Handoff or the old link has ended
  (docs/adr/0048).
- An adjacency costs what its active link costs: model's `Cost`, never zero, a coarse
  step by the order of magnitude of the bearer's nominal rate (`Cost::of_rate`: 1 at
  10 Gbit/s, four times as much a decade slower). A node's LSA lists each neighbour
  with that cost (frame version 8), and originates again, within the hold-down, when
  the set of neighbours or one of their costs changes. Routing weighs an edge, two
  nodes whose LSAs list each other, at the greater of the two costs; a route is the
  path of least cost (Dijkstra, summed as a `PathCost` of 64 bits), the first hop of
  lowest `NodeId` among equals, and the delivery tree of a publish is built over the
  same costs (docs/adr/0013, docs/adr/0048). With every link of one cost, routes and
  trees are those of hop count. The ttl counts hops, so `default_ttl` must cover the
  hops of the longest least-cost path.
- Only messaging-node (the composition) names a concrete link.
- messaging-sim does not use links at all; it models the network below messaging-proto (R-013).
- Finding neighbours (ADR 0004, ADR 0007) follows the same split: messaging-link defines the
  `Beacon` contract (datagrams and interface events per interface), messaging-proto's
  `Discovery` decides whom to dial on which segment and enforces the neighbour limit and
  the links per peer, messaging-runtime wires them and executes refusals, and the concrete
  beacon (IPv6 link-local multicast in messaging-link-quinn) is chosen by messaging-node.
  A segment of `Discovery` is an interface of one bearer: messaging-runtime numbers each
  (bearer, interface) it hears of in turn and keeps the number, so two bearers that number
  their interfaces alike never share a segment, and tells `Discovery` the bearer and the
  cost of each. `Discovery` dials a peer once on each bearer it heard it on, the cheapest
  first, up to `max_links_per_peer` (2 by default), never twice on one segment; the end
  that accepts a link knows its bearer but not its interface, so it only counts links per
  peer (docs/adr/0048).

An embedder can also supply its own raw channels and beacon through messaging-node's
`start_with` and `start_with_static` (docs/adr/0008, docs/adr/0009), the short forms for
one bearer, or several bearers, each with its own static addresses, beacon and profile,
through its `Builder`, which takes raw channels and QUIC bearers alike (docs/adr/0048). messaging-link-memory
is such a pair, in memory: tests above the link run the real messaging-proto, messaging-runtime
and TLS over it without binding a socket (docs/adr/0015). The channels
carry bytes only; messaging-node secures each one with the same TLS 1.3 as QUIC
(messaging-link-tls), so the embedder never handles keys, and messaging-node still names no
concrete link there.

The contract is decided in docs/adr/0002: a link is one reliable, ordered, message-oriented
channel to one peer, and exists only once that peer is authenticated and trusted.

## <a id="ddil"></a>The promises on DDIL links, and the two runs that check them

docs/adr/0019 lists what each part promises on denied, disrupted, intermittent and
limited links; docs/adr/0023 designs the two runs that check the rows, and
docs/adr/0031 gives the rows that are bounds their numbers. Both runs play the same
scenarios (`coordination/coordination-node/tests/ddil/`) and judge them with the same
checkers, which read only what an application saw, and both compare their verdicts
with `harness/ddil-expectations.txt`.

| Run | What plays a node | Where it runs |
|-----|-------------------|---------------|
| In-process | `start_on` over messaging-link-memory's shaped radio, paused time, one process | five cells in `cargo xtask check`; the whole matrix, three seeds, in `cargo xtask ddil`, which CI runs on pull requests and on main in four shares (`--partition K/4`, the job `ddil-cells`) and then the table of them all (`--table`, the job `ddil`; docs/adr/0035) |
| Netns | the example `ddil_node`, one process per node in a Linux network namespace, real QUIC and discovery, a link a veth pair whose ends hold permanent neighbour entries for each other (no neighbour discovery; docs/adr/0037), links shaped by netem and nftables | `cargo xtask ddil-netns`, which CI runs on pull requests in four shares that are each the whole verdict on their cells (`--partition K/4`, the job `ddil-netns`; docs/adr/0036) |

The netns run plays each of its scenarios with the in-process player too and fails
when a verdict differs (V2). It alone exercises L7 (a path that loses packets), L8
(lost beacons) and N6 (a process's peak memory). coordination-node's driver takes
the inputs that are ready at once in an order fixed by its state, so a seed of the
in-process run gives one transcript (docs/adr/0031).

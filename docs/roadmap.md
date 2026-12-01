# Roadmap

Where the project stands and what comes next. Decisions live in docs/adr/; this file
only orders them. An item moves into an ADR when work on it starts.

## Done

- Phase 0: agent harness (ADR 0001).
- Phase 1: link-state protocol in deterministic simulation (ADR 0003).
- Phase 2: link contract, QUIC links, runtime and meshd; three processes relay A to C
  through B (ADR 0002, ADR 0003).
- Signed flooding to every node, the application contract (`send`, `publish`,
  deliveries) and messaging-node, an embeddable library, so drone-mesh can run on this
  mesh; three meshd in a line flood through the middle one (ADR 0005; the demo is
  now scripts/publish-demo.sh, see ADR 0013).

## Built since, in the order decided

- ADR 0004 (accepted): predefined nodes on the same L2 segment find each other and
  link automatically, and recover after a restart.
- ADR 0006 (proposed): sequence numbers heal from copies held by peers, so a restart
  with a clock that went backwards or a restored VM is readmitted.
- ADR 0007 (accepted): discover on every interface over IPv6 link-local and link to
  the neighbours heard, first come first served up to 10, so nodes join and leave as
  radio range and interfaces change, and dual-homed nodes relay between segments.
  Replaces the ADR 0004 Chord selection and the IPv4 beacon.
- ADR 0008 (accepted): embedders plug their own link and beacon into messaging-node with
  `start_with`.
- ADR 0009 (accepted): embedders supply raw channels only; messaging-node runs the same
  TLS 1.3 as QUIC over each one (messaging-link-tls), replacing the ADR 0008 link proofs.
- ADR 0010 (accepted): three layers, messaging, coordination and application, shown in the
  directory layout (`messaging/`, `coordination/`) and enforced by arch-check. Changes the
  scope in AGENTS.md: payloads stay opaque to the messaging crates, not to the
  repository.
- ADR 0011 (accepted): the coordination layer. Entities (shared state,
  written only by the node that publishes them) and tasks (commands with a
  forward-only state machine
  that only the owner node advances) move here from drone-mesh as a sans-IO
  engine, a simulator and an embeddable composition. Bodies stay opaque bytes;
  drone-mesh keeps its domain types and its HTTP interface.
- ADR 0012 (accepted): the upper layer is named coordination, not messaging. The
  messaging contract narrows to messaging-types (no frames above the messaging layer), a delivery's
  `Source` says whether its node is claimed or verified, and coordination-node starts
  on a mesh node the caller started.
- ADR 0013 (proposed, implemented): a publish goes only to the nodes that subscribe
  to its topic, along a tree every node computes from the LSDB, instead of being
  flooded. Topics become names, subscriptions are exact or a prefix (`drone**`) and
  travel in the LSA, and an entity is published on its id and read through subscriptions
  with patterns (scripts/publish-demo.sh). drone-mesh pins the new revision next.
- ADR 0014 (proposed): applications stop writing codecs. The typed entry encodes
  every body as CBOR through serde, a kind is the hash of a type's name, a task type
  has a feedback and a result, a task can be cancelled, and registering a handler is
  what puts a kind in an entity's accept list.
- ADR 0015 (proposed, implemented): an application starts coordination with one
  call, `coordination_node::start(config)`, and no longer assembles the mesh node
  itself; `start_on` keeps the way in for an embedder's own link and configuration.
  The in-memory link of messaging-node's tests becomes a crate, messaging-link-memory, and
  coordination-node's driver tests run over it without sockets. drone-mesh pins the
  new revision next and calls `start`, or renames its call to `start_on`.
- ADR 0016 (proposed, implemented): the lower layer is named messaging, not mesh.
  `mesh/` becomes `messaging/`, every `mesh-` crate becomes `messaging-`, and
  `MeshHandle`, `MeshParts`, `MeshStatus`, `MeshStartError` and `MeshTime` become
  `Messaging...`. meshd, the wire format and the coordination layer keep their names.
  drone-mesh renames its crate paths and these identifiers next.
- ADR 0017 (proposed, implemented): whoever uses a messaging node owns it and calls
  it. `MessagingHandle`, `Deliveries`, `Runner` and `MessagingParts` are removed;
  messaging-node returns a `MessagingNode` whose requests return at once and whose
  `next` drives the node and returns the next delivery. coordination-node's driver
  becomes one loop over the engine and the node, and `start_on` takes the node.
  drone-mesh passes `started.node` to `start_on` next, if it calls `start_on`.
- ADR 0018 (proposed, implemented): meshd and the three demo scripts over it are
  removed. The repository ships libraries only; the entries above that name meshd or
  a script describe the tree of their day.
- ADR 0019 (proposed, implemented in part): what a link, a node, the delivery of a
  publish, an entity and a task each promise on DDIL links, row by row. `send`
  becomes a request, which the messaging layer retries until it is answered or its
  deadline passes, and a notification; on a channel an older message never follows
  a newer one; the messaging layer reports unreachable and restarted nodes. A task
  is a channel, so the interval and the Query go and a detail no longer goes back.
  A publish stays best effort. Two runs are to check the rows, one in a process
  over shaped in-memory links and one of processes in network namespaces; their
  design needs its own ADR. ADR 0021 implements the rows of requests, channels and
  tasks; the rows whose bound is open wait for the runs.
- ADR 0020 (accepted): `cargo xtask lint` runs when an agent stops and `cargo xtask
  check` ran at commit; ADR 0028 later removed the gate at commit.
- ADR 0021 (proposed, implemented): the protocol of ADR 0019. A request, a
  notification and a response are a header inside the Data frame; the origin
  retries a request from 1 s up to 30 s until its deadline; a channel message
  carries the sender's run and a number, and the LSA carries the run, so a restart
  is learned through routing. A task's Create, Cancel and DONE are requests and its
  changes while RUNNING are notifications; the frame version and the coordination
  format both become 3.
- ADR 0022 (proposed, implemented): a model layer, `model/`, below messaging and
  coordination. messaging-types becomes the crate model and also holds the port
  `Messaging`, the former `Runtime` trait of messaging-runtime, with `Status` and
  `Counters`. `MessagingNode` is removed: messaging-node hands out a
  `Box<dyn Messaging>` and coordination-node's `start_on` takes one. Any crate may
  depend on model; the contract crates of R-017 are messaging-node and messaging-sim.
  drone-mesh renames `messaging_types` to `model` and `MessagingNode` to
  `Box<dyn Messaging>` next, where it names them.
- ADR 0023 (proposed, implemented in part): the two runs of ADR 0019. One set of
  scenarios and checkers reads what an application saw; `cargo xtask ddil` plays
  them in one process over the in-memory radio, which gains a delay, a rate, a
  stall and a seed, and `cargo xtask ddil-netns` plays them as processes in Linux
  network namespaces shaped by `tc netem`, in CI on pull requests.
  `harness/ddil-expectations.txt` holds the verdict expected of each row on each
  profile. T2, T6 and L4 at 9 600 bit/s were unmet until ADR 0026. The bounds
  measured for L2, N2, E5 and V1 are proposed there for ADR 0019. The skill
  verify-mesh tells an agent how to run and read both.
- ADR 0024 (proposed, implemented): each node traces itself through `tracing`:
  messaging-runtime and coordination-node emit spans and events joined by node,
  link, request and task ids, and a task is a span. Whatever a node drops it counts
  and names, which message and why (`Diagnostic`), and a counter cannot grow
  without one. No product crate installs a subscriber (R-019).
- ADR 0025 (accepted): `cargo xtask check` leaves the 100-node simulations to
  `cargo xtask ci`, and a simulation verifies each signature once.
- ADR 0026 (proposed, implemented but for the lanes): a link decides what to send
  when it can send (`Node::poll_transmit`). Control frames go first, then messages,
  then publishes; a newer publish or LSA replaces a waiting one; a request carries
  the time it has left, and one with none is not sent. The writer queue is gone.
  T2, T6 and L4 are met at 9 600 bit/s. Lanes of a link, which would let a Hello
  pass a frame that takes longer than the dead interval, wait (L19).
- ADR 0027 (proposed, implemented): bodies are protobuf, and a fourth layer, `api/`,
  above coordination. api-grpc holds mesh.proto and the stubs protox and tonic
  generate from it; meshd serves one node over gRPC on a Unix domain socket, so an
  application in any language publishes, subscribes, runs and serves tasks. The
  repository ships one binary again, `meshd`. coordination-node gains a raw server
  and a raw task client and re-exports `node_id`. drone-mesh moves its bodies from
  CBOR to protobuf next.

- ADR 0028 (proposed, implemented): no git hook runs a gate; CI gates pull requests
  and pushes to `main`.
- ADR 0029 (proposed, implemented): meshd logs on stderr (`--log-filter`, `RUST_LOG`,
  `--log-format text|json`); R-019 lets meshd alone ship a subscriber, and no
  product crate an exporter.
- ADR 0030 (proposed, implemented): a node that receives a message stamped with a
  run of its sender it does not hold asks for the sender's LSA (`LsaRequest`, frame
  version 4), hop by hop toward the sender, so a restarted node is heard within
  tens of milliseconds instead of up to the 30 s refresh.
- ADR 0031 (proposed, implemented): the bounds of L2, N2, E5 and V1 are verdicts of
  `cargo xtask ddil`, which CI runs; the netns run checks L7, L8, N6 and V2 (the
  verdicts of the two runs agree), plays `limited-9k6`, and coordination-node's
  driver takes ready events in a fixed order.
- ADR 0032 (proposed, implemented): CI runs the 100-node simulations in four
  shares of their own (`cargo xtask simulations --partition K/4`) beside
  `cargo xtask ci-gate`; one job had passed its 30 minutes since 2026-11-28.
- ADR 0033 (proposed, implemented): `WatchTask` follows a task the node holds by
  its id, so a client of meshd takes up a task after its `RunTask` stream ended.
- ADR 0034 (proposed, implemented): the delay before a static address is dialed
  again grows only after a link that never became adjacent, such as one refused at
  the neighbour limit; a link lost to range after a short contact is dialed again
  after a second, so every link of `intermittent-5-30` comes up in every contact and
  V1 is met there. `RuntimeConfig::stable_link_ms` is gone. The DDIL checkers count
  a contact or a task that never finished within a bound that fit.
- ADR 0035 (proposed, implemented): the dev profile builds coordination-node, whose
  tests are the in-process DDIL run, at opt-level 1, and CI plays the cells of
  `cargo xtask ddil` in four shares (`--partition K/4`) and then the table of them
  all (`--table`); the job had taken 30 minutes. A cell whose file is missing is a
  difference of the table.
- ADR 0036 (proposed, implemented): CI plays the netns run in four shares
  (`cargo xtask ddil-netns --partition K/4`, the harness's `--partition K/N`), each
  the whole verdict on its cells, on the cache of the in-process run's jobs; the job
  had taken 31 to 34 minutes, nine tenths of it waiting for scenario time.
- ADR 0037 (proposed, implemented): the links of the netns run have no neighbour
  discovery. Each end of a veth pair gets a MAC of the harness's own, so its
  link-local address is known beforehand, and holds a permanent neighbour entry for
  the other end, made again when the link comes back into range. On `limited-9k6`
  the kernel's probes had waited behind seconds of netem queue, failed, and taken
  links down as `dead`. The send window at low rates and from when N2 and E5 are
  measured stay open.
- ADR 0039 (proposed, implemented): a QUIC link has a congestion controller of its
  own that follows the delay of the path, keeping the queue below it to about two
  seconds of air on a slow path without throttling a fast or long one, and takes a
  message only when the window lets quinn send all of it at once, the send window
  the ceiling: quinn holds its acknowledgements back while stream data waits behind
  the window, and two loaded ends that both did so stalled until a probe timeout and
  their link died. Its peer is asked to hold an acknowledgement up to 200 ms so it
  rides on data. On 9 600 bit/s a frame spends under 3 s in the link instead of 20
  to 35 s.
- ADR 0040 (proposed, implemented): a node answers a peer it hears for the first
  time since it forgot it with an early announcement, whatever early announcements
  it made before, though no sooner than one startup interval after its last
  announcement, so newcomers arriving together share one. A node notices its interface back up to 2 s after its neighbours,
  deaf meanwhile, and a neighbour that had spent its one early announcement per
  interval on another newcomer left it unlinked for a whole 5 s contact of
  `intermittent-5-30` (L2 and V1 unmet on the netns run).
- ADR 0041 (proposed, implemented): N2 on a link of 9 600 bit/s or slower has a
  bound of its own, 12 s, in both runs. QUIC's handshake alone is about 3.4 s of air
  a link at that rate, so the netns run, 7.5 s after ADRs 0038 and 0039, could not
  meet the 5 s the in-process run had given. A link other than QUIC on slow radios
  is left open.
- ADR 0042 (proposed, implemented): a Hello names no node. It is its header and
  one byte, whether the sender has heard its peer on the link: the link layer has
  already proven who the peer is. 29 bytes on a link where it was 93, each second
  on every link; the frame version is 5.
- ADR 0043 (proposed, implemented): a frame writes a node as a short name of two
  bytes in place of its 32, on a link whose two ends were given the same names and
  said so in their Hellos. A `NodeId` stays the key, in the API and in what is
  signed; names are configuration (`Config::names`, meshd's `--name`). Without
  names, or where two lists differ, frames are as before.
- ADR 0044 (proposed, implemented; supersedes ADR 0043): a `NodeId` is a number, a
  `u16`, that the mesh's issuer gives a node in a signed member record; the key only
  proves the node owns it. Every frame writes a node in two bytes again in one form,
  signatures cover the mesh's id, `Membership` replaces the trust list and the names,
  and meshd gains `public-key` and `issue`, whose ledger keeps a number from being
  given twice. Frame version 6, coordination format 4; the gRPC contract's node ids
  are `uint32`. drone-mesh issues records and passes them to `Config` next.
- ADR 0045 (proposed, implemented): meshd for an operator. `meshd run --config` reads
  a TOML file (flag over file over default, an unknown key refused) that holds the
  mesh, its issuer and the member records as the flags do, and also what tunes a
  node, which reaches meshd as coordination-node's `Config::tuning`;
  `meshd check-config` reads what `run` would, says which number the records give
  the node and starts nothing, `meshd keygen` makes a seed file only its owner reads
  and prints its public key, and `GetStatus` with `meshd status` gives a node's
  links, routes and counts.
- ADR 0047 (proposed, implemented but for a first run of the workflow): a release
  is a tag `vX.Y.Z`: `cargo xtask dist` packs meshd for x86_64 and aarch64 Linux with
  mesh.proto, a systemd unit and its configuration file, and
  `cargo xtask client-python` builds and tests the Python client `meshd_client`,
  whose stubs are generated when it is built. `release.yml` has not run yet, and the
  unit has not been started under systemd.
- ADR 0048 (proposed, implemented): a node has several bearers, a peer is one
  adjacency, and an LSA carries a cost. A node holds any number of bearers (a
  transport, its beacon and a profile), built with messaging-node's `Builder`; the
  links to one peer are one adjacency whose two-way link of least cost carries its
  traffic, with the others on standby, what waits for the peer kept across a switch
  and read in the order sent; the LSDB is exchanged and an LSA flooded once per
  adjacency; discovery dials a peer once on each bearer it heard it on, up to
  `max_links_per_peer`. An LSA lists each neighbour with the cost of the adjacency, a
  coarse step by the order of magnitude of its bearer's nominal rate (`Cost::of_rate`,
  `Builder::cost`); routes and delivery trees follow the paths of least cost, and
  `meshd status` shows the cost of each route and adjacency. Frame version 8.

## Next

- Left by ADR 0045 and ADR 0047: a first run of `release.yml`, which makes a draft
  release a person publishes, and of the unit under systemd; a container image,
  reload, status as JSON and per link.

## Future (not scheduled, each needs its own ADR)

- **An HTTP gateway in front of meshd.** meshd serves entities and tasks over gRPC
  on a Unix domain socket (ADR 0027); drone-mesh's own daemon serves them over HTTP
  and SSE (its docs/meshd-api.md). Put a gateway in front of the gRPC service when a
  browser needs one.
- **End-to-end authenticity of Data.** Today a relay can forge `src` (ADR 0003,
  Consequences). Sign Data at the origin so the destination can verify it. Floods
  are already signed (ADR 0005). ADR 0011 relies on this for the author of a task
  and for its status.
- **Choosing neighbours.** ADR 0007 links first come first served up to a limit, so
  the links can partition although radio connects everyone. Prefer neighbours that
  keep the graph connected or have better links, and hold back unstable ones.
- **Gossip-based membership.** Spread the member records of ADR 0044 at run time,
  fetch the record of a number a node does not hold, and revoke or expire records,
  so that admission and key rotation need no new configuration of every node. This
  subsumes key revocation from the ADR 0003 exclusions.
- **Publish/subscribe dissemination.** Applications publish to and subscribe to
  topics instead of addressing a node. A publish is sent into the mesh as is; a
  subscribe fetches current data from neighbours. ADR 0005 is the first step
  (flooding, no retention) and ADR 0013 the second (routing by subscription);
  fetching on subscribe and recovering a publish lost on the tree remain.
  Payloads stay opaque bytes; topics are a dissemination concept, not an entity model.

- **Priorities an application sets.** A link orders three fixed classes (ADR 0026);
  nothing lets an application put one topic or task before another, limit a rate or
  say how long a publish is worth sending (D7). The lanes of ADR 0026 (L19) belong
  here.
- **Entities and tasks that outlive a restart.** The stores are in memory (T8).
- **Media.** A link is one reliable, ordered channel and a payload at most 65 363
  bytes: no object larger than that, and nothing that may be lost, such as video.

- **Control traffic on a slow bearer.** Costs keep traffic off a slow bearer while
  a better path exists (ADR 0048), but every LSA crosses a slow bearer that is the
  only bridge between two parts of a mesh: about 3.5 kbit/s on 100 nodes of ten
  neighbours with the default 30 s refresh, measured in messaging-sim. A budget for
  control traffic per bearer, and a measured cost (ETX, round-trip time) with
  hysteresis, a second cost per kind of traffic, and naming bearers in meshd's file,
  are left open there.

Still excluded by ADR 0003 and not planned yet: NAT traversal, sharing load across
several paths or the links of one peer (ADR 0048 keeps one link per peer active and
one route per destination), flooding rate limits, hierarchical areas.

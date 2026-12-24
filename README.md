# mesh

P2P mesh network layer in Rust, inspired by Anduril Lattice Mesh.
Status: entities and tasks over a mesh that is checked on DDIL links, served by
the daemon meshd.

## Use it

A Rust application depends on coordination-node and starts a node with one call,
from a key, a listen address and the nodes it trusts;
`coordination/coordination-node/tests/examples.rs` starts one from a file of member
records and publishes an entity, and is compiled with the tests. Nodes
that trust each other find each other on the segment by IPv6 link-local multicast
and relay for the ones out of reach. A node with several interfaces, such as a radio, a
cellular modem and a wire, uses them all without being told: see
[Interfaces and seeds](#interfaces-and-seeds).

An application in any other language runs the daemon meshd, the one binary the
repository ships, below.

Whole meshes run in one process in the tests:

- `coordination/coordination-node/tests/three_nodes.rs`: entities and tasks across
  three nodes, over the in-memory link and over QUIC on loopback.
- `messaging/messaging-node/tests/custom_link.rs`: the messaging layer over an
  embedder's own link, with nodes moving in and out of range.
- `messaging/messaging-node/tests/embed.rs`: the messaging layer over QUIC.
- `messaging/messaging-node/tests/networks.rs`: nodes linked over two interfaces at once,
  one of them discovered by a beacon of the embedder's own.
- `api/meshd/tests/two_nodes.rs`: two nodes, each behind meshd on its own two sockets,
  driven through the generated gRPC clients.

## Use it from any language

meshd is one node of a mesh, served over gRPC on two Unix domain sockets, each with
a service of its own. Whoever may open the socket of applications (`--socket`,
`socket` under `[node]`) may use the node's entities and tasks: the contract is
`api/api-grpc/proto/mesh/v1/mesh.proto`, the service `mesh.v1.Mesh`. Whoever may open
the admin socket (`--admin-socket`, `socket` under `[admin]`) may read the node's
links, routes, link state, peers, counts and log: the contract is
`api/api-grpc/proto/mesh/admin/v1/admin.proto`, the service `mesh.admin.v1.Admin`,
which the `meshd status`, `links`, `routes`, `lsdb`, `peers`, `dump` and `logs`
commands call. A call of one service on the other's socket fails with UNIMPLEMENTED,
so an application given only the first cannot read the node's links, routes, link
state, peers, counts or log; `GetNode` still tells it which nodes are adjacent and
which the node reaches.

### Task calls

Use `Call` for a single result or `RunTask` to also receive acceptance
(`PENDING`) and optional progress (`RUNNING`). Both finish with `DONE`.
Feedback can be skipped. An application failure is a result with outcome
`FAILED`. Rejection and communication failures are RPC errors.

On the serving side, open `Serve` and publish the entity periodically.
Start succeeds when the application decides to begin execution. Cancel
succeeds when the application accepts the cancellation request. Each
decision is the response to the original request. Queueing an offer
alone leaves the caller waiting. A full queue returns resource exhaustion,
a disconnected agent returns unavailable, and explicit refusal returns
failed precondition. The typed Rust server decodes the spec
and checks `Handler::accepts` before acceptance. Handlers accept valid specs
by default. A malformed spec returns `InvalidSpec`, an unsupported task
kind returns `KindNotAccepted`, and a handler refusal returns `Rejected`.
The typed server accepts cancellation only while a handler is running.
After the handler returns, its result can still be waiting for acknowledgement.
`TaskClient::call` decodes only the final result. Use `TypedTask::next` to
decode feedback as well.

In Rust, each raw `AgentEvent::Start` or `AgentEvent::Cancel` carries a
one-use `reply`. Call `reply.accept().await` to accept the request or
`reply.reject().await` to refuse it. Dropping the responder or
closing the server releases undecided offers as unavailable. Success
confirms the local node committed the response. The caller can still
time out before receiving it.

Answer each `Start` or `CancelRequested` with a `Reply` echoing its
`request` and setting `accepted`. After accepting a start, send zero or
more progress reports and one completion. Each `Report` carries the
task ID, author node, state (including the final outcome) and detail.
Use distinct `request_id` values to correlate replies, reports and publishes
with their acknowledgements or refusals. A completion acknowledgement
means the author's daemon received the result. A feedback acknowledgement
only confirms local submission. A completion request ends after 90 seconds.
The typed Rust server sends it again for up to an hour while the author is in
reach, 8 at once for each author. It refuses a start as RESOURCE_EXHAUSTED
while 512 results wait for its author, and reports a result too large to send
as failed. Every other client repeats a completion that was refused with
DEADLINE_EXCEEDED, UNAVAILABLE or RESOURCE_EXHAUSTED. A NOT_FOUND then means
the call already ended. If the local node has no route, feedback submission
fails with unavailable.

`wait_ms` bounds discovery, `lifetime_ms` bounds start acceptance (up to
one hour), and `timeout_ms` bounds the whole call after discovery
(default one hour). Keep the owner and task ID for `CancelTask` on the
author node while the call is live. Closing a stream or timing out does
not stop application work. Only a final `CANCELLED` confirms cancellation.
If completion arrives first, an outstanding `CancelTask` still returns the
agent's decision. Its success response contains the task as it was when
cancellation was requested, with `cancel_requested` set. A timeout leaves
the decision unknown. The original call can still receive `CANCELLED`.
If both deadlines coincide, a valid cancellation report received before
the call deadline completes the call even if the Cancel decision was lost.
A new report at the deadline is too late.

The application owns execution, deduplication across calls, and any
recovery. Omit the optional 16-byte ID to generate a fresh one. Never
reuse an ID. Messaging suppresses retransmissions within a bounded
in-memory window. Coordination reserves the maximum encoded decision size
per incoming request. Request bytes, response bytes and entry counts remain
bounded across the node. Committing a response frees the request body budget.
Until the original deadline, the node recognizes a retry by its source and
request ID and replays the cached response. For 60 seconds after it, the node
drops a retry that was still on its way. A node holds at most 1,024 requests
that wait for an answer. It remembers at most 16,384 requests, answered ones
included, until their deadlines: a Start with a lifetime of one hour is
remembered for that hour, and a completion for its 90 seconds. One node never
takes more than the room left free, so alone it gets half: one owner can
complete about 90 calls per second at one author. When the room is short, the
node first forgets requests past their deadlines. A request refused at these
limits is retried until its own deadline. The admin counter
`incoming_requests_full` counts the refused copies.

Serve sessions are local. Reopening Serve for the same entity on the same
owner lets the application report on a live call using the original author
and task ID. Cancel goes to the current agent for that entity and task kind.
The application must recover its own work, reject unknown cancellations
and prevent conflicting reports. Closing Serve revokes outstanding offers
and local handles. One Serve stream takes at most 64 unacknowledged reports
and refuses more with RESOURCE_EXHAUSTED. Reports it took before the client
ended the stream still go to their authors, though their acknowledgements may
not come back. No work is replayed.

Upgrade peers together for Task RPC v2. Report revisions increase across
Serve replacements, and across a daemon restart as long as the wall clock does
not go back. A daemon restart resets the deduplication window and loses the live
calls it authored. An author is not told that an owner restarted or went out of
reach: the call goes on until a report or its timeout.
Recovery across daemon restarts is not guaranteed. Reopen Serve, republish
and reconcile ambiguous results before starting new work.

Generate a client from mesh.proto with your language's gRPC tools and connect to
`unix:<socket path>`. Types are the protobuf full
names of your own messages (`acme.Drone`), and bodies are those messages, encoded by
the client.

    cargo build -p meshd --release
    # Once for the mesh: the issuer's key seed, kept away from the nodes, and the mesh id.
    meshd keygen --out issuer.seed > issuer.key   # a fresh seed, mode 0600; prints its public key
    head -c 16 /dev/urandom | xxd -p -c 32 > mesh.id
    # For each node: its key seed, and its record, issued once.
    meshd keygen --out a.seed > a.key
    meshd issue --issuer-seed-file issuer.seed --mesh $(cat mesh.id) \
        --node 1 --key $(cat a.key) --ledger ledger >> members
    # ... b as node 2, and so on; then give every node the same members file.
    meshd run --seed-file a.seed --listen '[::]:7300' --socket /tmp/meshd-a.sock \
        --admin-socket /tmp/meshd-a-admin.sock \
        --mesh $(cat mesh.id) --issuer $(cat issuer.key) --members-file members \
        [--dial <address of a seed>] [--no-discover]

A node's id is the number its record gives it. A node joins only
with a record of the mesh's issuer, its own among the records it is given, and
links only to nodes whose records it holds. `meshd issue` keeps every record it
signs in its ledger and refuses to give a number to a second key, or a key a second
number, unless `--rotate` and a higher `--revision` give a node a new key; keep the
ledger with the issuer's seed, since nothing else prevents one number being given to
two nodes. `meshd public-key --seed-file <file>` prints the public key of a seed
again.

(`meshd` is `target/release/meshd`.) A node that stays is run from a file instead:

    cp api/meshd/examples/meshd.toml /etc/meshd/meshd.toml    # every key, at its default
    meshd keygen --out /var/lib/meshd/seed                     # its public key, for the issuer
    # write mesh, issuer and members_files in the file, and the records in the file it names
    meshd check-config --config /etc/meshd/meshd.toml          # would `run` take it?
    meshd run --config /etc/meshd/meshd.toml
    meshd status --config /etc/meshd/meshd.toml                # or --admin-socket <path>

The file is TOML. `[node]` holds what the flags say (`seed_file`,
`listen`, `socket`, `socket_group`, `mesh`, `issuer`, `members`, `members_files`), each
`[[interface]]` a rule for some interfaces of the machine, and `[admin]` the admin socket
(`socket`, `group`); `[discovery]` holds the seeds, and with `[protocol]` and `[link]` tunes
the node (the neighbour limit, the Hello and dead intervals, the send window of a
link and the rest, each with its default when absent); `[log]` holds the filter and
the format. A flag wins over the file, and `--member`, `--members-file` and `--dial` add
to its lists: `--dial <address>` adds a seed. A key meshd does not know, or timing that cannot work, ends `run` and
`check-config` with the reason and the line; `check-config` also says which number
the records give the node, or that none holds its key. `meshd status` prints what the node sees: each other
node with whether it is adjacent and reachable, and every count of what was
dropped, timed out or sent again that is not zero; a program reads the same from the
rpc `GetStatus`. `meshd links`, `routes`, `lsdb` and `peers` print its links, the
first hop toward each node, the link state it holds and the peers it may link to,
with what holds each dial back. A link names its interface, its cost and the round trip
the cost was measured from; the link state says of each node over which of its interfaces,
by number, it is linked to whom and at what cost; and `peers` has one line for a seed,
however many interfaces it is dialed from. These four and `status` take `--json`, and then
print the answer of their rpc as one JSON value, its fields named as in admin.proto, for
a program or an agent; `meshd dump` prints all five in one JSON object, to attach to a
report.

### Interfaces and seeds

A node uses every interface of its machine, as they come and go: near each it finds the
other nodes by IPv6 link-local multicast, it may hold a link to the same node over several,
and a message takes the links whose costs add up to the least. The cost of a link is
measured from its round trip; it does not know how much more the link could carry. The
file is needed only for what a node cannot find out by itself:

    [discovery]
    seeds = ["10.20.0.1:7300"]    # nodes to start from, where multicast does not reach

    [[interface]]
    name = "docker*"              # leads to no other node: leave it alone
    use = false

    [[interface]]
    name = "wwan*"                # metered: only for what the others cannot carry
    extra_cost = 50

`seeds` are for networks without multicast, such as a cellular or a satellite one; one node
that can be reached is enough, since the rest is learnt from it. Leave out the interfaces of
containers (`docker*`, `veth*`), and give a metered link an `extra_cost`, 0 to 1000, on top
of what is measured: 10 up to 8 ms, 24 around 50 ms, 520 above a second. The first
`[[interface]]` whose `name` matches counts, so one file may serve every machine, and
`check-config` says which interfaces of this one the file leaves. A `listen` of one address
needs an interface the node uses that holds it, and only `run`, on the machine itself, finds
that out for certain: `check-config` still takes the file, for it may be for another machine,
and says when `run` would refuse it here as things are now.

Each interface gets a QUIC socket of its own, bound to it, so that what is sent over a link
leaves by its interface whatever the routing table prefers. That holds for a `listen` of one
address too. On Linux it needs 5.7 or later, or CAP_NET_RAW; `run` says so when it is
refused. `listen = "[::]:<port>"` takes IPv4 as well. On an IPv4 address, or on one IPv6
address that is not link-local, the node finds no one, since multicast needs the IPv6
link-local address of an interface: `run` and `check-config` warn of it, and refuse it when
the file says `enabled = true` under `[discovery]`.

A Rust application gives the same rules as `QuicConfig::interfaces`, and passes `start` the
seeds and how the node discovers: `Discovery::custom` takes a function that makes a
`LinkBeacon` for each interface.

### Sockets, logs and metrics

`meshd run` refuses a socket path that exists and removes both sockets when it is
interrupted or terminated. Whoever may open a socket may make every call of its
service, so `run` also refuses a socket its umask leaves writable by others: run it
under a umask such as 007 (the unit's) or 077. To give each socket to its own users,
name a group for it (`--socket-group`, `socket_group` under `[node]`;
`--admin-group`, `group` under `[admin]`), by name or number: `run` makes it the
socket's group and gives the socket mode 0660 before it listens, so the group's
members may connect and other users may not. Without a group, the socket of
applications has the mode the umask leaves, and the admin socket mode 0600:
meshd's user's alone, and root's. meshd's user must be a member of the
group unless it runs as root, and the directory that holds the socket must let
those users in, and let no one but meshd's user write to it, an ACL included:
whoever may write it may replace the socket. `check-config` and `run` refuse a group that does not exist, or
whose number, 4294967295, chown reads as "leave the group as it is", and a group
meshd cannot give the socket to stops `run` before the node starts; only `run`
finds out whether meshd's user may give a socket to a group. It warns when
others than its owner can read the seed file. It logs on stderr: its node id, listen address,
sockets and metrics address once it serves, and why it stops, at `info`; each client stream opened and
closed at `debug`. `--log-filter` (else `RUST_LOG`, else the file's `filter`, else
`info`) chooses what, in `RUST_LOG`'s syntax (`--log-filter meshd=debug,info`), and
`--log-format json` writes one JSON object a line. To read a running node's DEBUG
without restarting it or changing its file, ask it for a while:

    meshd logs --config /etc/meshd/meshd.toml --filter messaging_runtime=debug --for 30s
    meshd logs --config /etc/meshd/meshd.toml --recent 200 --for 1s --json

`meshd logs` prints the events `--filter` matches (`info` without it), DEBUG and
TRACE included, until `--for` has passed or it is interrupted; `--recent <n>` first
prints the last `n` of the 1024 events at `info` and above the node keeps. The filter
lasts as long as the command: the node's stderr does not change, and when the command
ends, killed or not, the node stops evaluating what it asked for. `--json` prints each
event as the `LogEvent` of the rpc `WatchLog`, one JSON value a line. A filter names
the targets `messaging_runtime`, `messaging_link_quinn`, `coordination_node` and `meshd`.

For a scraper such as Prometheus or the OpenTelemetry Collector's `prometheus`
receiver, `meshd run --metrics-listen 127.0.0.1:9464` (or `listen` under
`[metrics]`) serves `GET /metrics` over plain HTTP in Prometheus' text format: the
counts of `meshd status` as `mesh_<layer>_<name>_total` counters and the node's id
and its numbers of nodes, subscriptions, pending requests and open channels as
gauges. It is off by default; it reads and changes nothing else, and it has no
authentication, so bind it to an address only the scraper reaches.

`api/meshd/examples/drone.rs` is a client written against the generated Rust stubs
only: `drone serve <socket> drone/7` serves a drone and flies the `acme.GoTo` tasks
it is offered, and `drone run <other socket> drone/7 3 -4` waits for it and sends it
there.

`api/meshd/examples/python/drone.py` is the same client in Python, on the client of
`clients/python`, with its types in `acme.proto` next to it; it talks to the Rust one
through the mesh either way round:

    pip install ./clients/python grpcio-tools
    python -m grpc_tools.protoc -I api/meshd/examples/python --python_out=<stubs> acme.proto
    PYTHONPATH=<stubs> python api/meshd/examples/python/drone.py serve <socket a> drone/7
    PYTHONPATH=<stubs> python api/meshd/examples/python/drone.py run <socket b> drone/7 3 -4

A client built on gRPC's C core, such as Python's grpcio, sends a socket path that
holds a `/` as a percent-encoded `:authority`, which meshd's HTTP/2 server refuses
(`INTERNAL`, `RST_STREAM` with error code 1); `meshd_client.channel` sets the channel
option `grpc.default_authority` to `localhost` for that reason.

## Install

A release holds meshd for x86_64 and aarch64 Linux (glibc 2.35 or later), with a
systemd unit, and a Python client. None is tagged yet; `cargo xtask
dist` builds the same archive from a checkout, into `target/dist/`. A tag `vX.Y.Z`
is the workspace version in Cargo.toml, and `V` below is the tag
without its `v`.

    V=0.0.0; T=x86_64-unknown-linux-gnu     # or aarch64-unknown-linux-gnu
    curl -LO https://github.com/tom-ok1/mesh-net/releases/download/v$V/meshd-$V-$T.tar.gz
    curl -LO https://github.com/tom-ok1/mesh-net/releases/download/v$V/SHA256SUMS
    sha256sum -c --ignore-missing SHA256SUMS
    tar -xzf meshd-$V-$T.tar.gz && cd meshd-$V-$T

    sudo install -m 0755 meshd /usr/local/bin/meshd
    sudo install -D -m 0644 sysusers.d/meshd.conf /etc/sysusers.d/meshd.conf && sudo systemd-sysusers
    sudo install -D -m 0644 meshd.toml /etc/meshd/meshd.toml
    sudo install -m 0644 systemd/meshd.service /etc/systemd/system/meshd.service

    # The node's key; its public key goes to the mesh's issuer, who answers with a record.
    sudo install -d -o meshd -g meshd -m 0700 /var/lib/meshd
    sudo -u meshd meshd keygen --out /var/lib/meshd/seed
    # Write `mesh`, `issuer` and `members_files` in /etc/meshd/meshd.toml and the records of
    # the mesh, this node's among them, one a line in /etc/meshd/members; then:
    sudo meshd check-config --config /etc/meshd/meshd.toml
    sudo systemctl daemon-reload && sudo systemctl enable --now meshd
    sudo meshd status --config /etc/meshd/meshd.toml

The unit runs meshd as the user `meshd`, with the node's seed in
`/var/lib/meshd/seed` (it makes one at its first start if none is there;
`sudo meshd public-key --seed-file /var/lib/meshd/seed` prints the key the issuer
needs), and serves on `/run/meshd/meshd.sock`. meshd does not start until a record
in `/etc/meshd/members` holds that key. A member of
the group `meshd` may use the node: `sudo usermod -aG meshd <user>`, or
`SupplementaryGroups=meshd` in the application's own unit. The admin socket,
`/run/meshd/admin.sock`, is the user `meshd`'s alone: ask it with `sudo`, as above.
To let applications use the node through a group of their own, or operators ask it
without `sudo`, give each socket a group of its own, and meshd's user both:

    sudo groupadd mesh-apps && sudo groupadd mesh-admins
    # In /etc/meshd/meshd.toml: socket_group = "mesh-apps" under [node],
    # group = "mesh-admins" under [admin].
    sudo systemctl edit meshd       # [Service]
                                    # SupplementaryGroups=mesh-apps mesh-admins
    sudo systemctl restart meshd
    sudo usermod -aG mesh-apps <application's user>
    sudo usermod -aG mesh-admins <operator>

`examples/meshd.toml` in the archive holds every key of the configuration file at
its default.

### From Python

    pip install ./clients/python        # or the wheel of a release

    from google.protobuf.wrappers_pb2 import StringValue
    from meshd_client import connect, pb, type_name

    with connect("/run/meshd/meshd.sock") as mesh:
        print("node", mesh.GetNode(pb.GetNodeRequest()).id)
        mesh.PublishEntity(pb.PublishEntityRequest(
            id="note/1", type=type_name(StringValue), lifetime_ms=60_000,
            body=StringValue(value="hello").SerializeToString()))
        request = pb.SubscribeRequest(pattern="note/**", known_types=[type_name(StringValue)])
        for event in mesh.Subscribe(request):
            if event.WhichOneof("event") == "changed":
                print(event.changed.id, StringValue.FromString(event.changed.body).value)

`connect` returns the generated stub of `mesh.v1.Mesh` on a channel that already
names an authority, so every call of mesh.proto is a method of it; `pb` holds its
messages. Your own types are your own protobuf messages.
`cargo xtask client-python` builds the package and tests it against a meshd built
from the same checkout.

## Setup

Requires rustup, plus `ast-grep`, `cargo-nextest`, `cargo-deny`:

    npm install -g @ast-grep/cli        # or: cargo install --locked ast-grep
    cargo install --locked cargo-nextest cargo-deny

## Gates

    cargo xtask lint     # static gate, runs when an agent stops
    cargo xtask check    # fast gate (lint + tests but the 100-node simulations), run it before you push
    cargo xtask ci       # full gate, what CI runs on every pull request and push to main
                         # (there as ci-gate, real-clock and three shares of `simulations`)

See AGENTS.md (agent instructions), docs/rules.md (every rule and its enforcer)
and harness/arch.toml (crate boundaries).

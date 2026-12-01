# mesh

P2P mesh network layer in Rust, inspired by Anduril Lattice Mesh.
Status: MVP done (Phase 1 and 2); predefined nodes find each other on the segment (ADR 0004).
See docs/adr/0002 and 0003; what comes next is in docs/roadmap.md.

## Use it

A Rust application depends on coordination-node and starts a node with one call,
from a key, a listen address and the nodes it trusts (ADR 0015); the example at the
top of `coordination/coordination-node/src/lib.rs` is compiled with the tests. Nodes
that trust each other find each other on the segment by IPv6 link-local multicast
and relay for the ones out of reach (ADR 0007).

An application in any other language runs the daemon meshd, the one binary the
repository ships (ADR 0027), below.

Whole meshes run in one process in the tests:

- `coordination/coordination-node/tests/three_nodes.rs`: entities and tasks across
  three nodes, over the in-memory link and over QUIC on loopback.
- `messaging/messaging-node/tests/custom_link.rs`: the messaging layer over an
  embedder's own link, with nodes moving in and out of range.
- `messaging/messaging-node/tests/embed.rs`: the messaging layer over QUIC.
- `api/meshd/tests/two_nodes.rs`: two nodes, each behind meshd on its own socket,
  driven through the generated gRPC client.

## Use it from any language

meshd is one node of a mesh, served over gRPC on a Unix domain socket; whoever may
open the socket may use the node. The contract is
`api/api-grpc/proto/mesh/v1/mesh.proto`: generate a client from it with your
language's gRPC tools and connect to `unix:<socket path>`. Types are the protobuf full
names of your own messages (`acme.Drone`), and bodies are those messages, encoded by
the client.

    cargo build -p meshd --release
    # Once for the mesh: the issuer's key seed, kept away from the nodes, and the mesh id.
    head -c 32 /dev/urandom | xxd -p -c 64 > issuer.seed
    head -c 16 /dev/urandom | xxd -p -c 32 > mesh.id
    target/release/meshd public-key --seed-file issuer.seed > issuer.key
    # For each node: its key seed, 64 hex digits, and its record, issued once.
    head -c 32 /dev/urandom | xxd -p -c 64 > a.seed
    target/release/meshd issue --issuer-seed-file issuer.seed --mesh $(cat mesh.id) \
        --node 1 --key $(target/release/meshd public-key --seed-file a.seed) \
        --ledger ledger >> members
    # ... b as node 2, and so on; then give every node the same members file.
    target/release/meshd run --seed-file a.seed --listen '[::]:7300' --socket /tmp/meshd-a.sock \
        --mesh $(cat mesh.id) --issuer $(cat issuer.key) --members-file members \
        [--dial <address of b>] [--no-discover]

A node's id is the number its record gives it (docs/adr/0044). A node joins only
with a record of the mesh's issuer, its own among the records it is given, and
links only to nodes whose records it holds. `meshd issue` keeps every record it
signs in its ledger and refuses to give a number to a second key, or a key a second
number, unless `--rotate` and a higher `--revision` give a node a new key; keep the
ledger with the issuer's seed, since nothing else prevents one number being given to
two nodes.

`meshd run` refuses a socket path that exists and removes the socket when it is
interrupted or terminated. It logs on stderr: its node id, listen address and
socket once it serves, and why it stops, at `info`; each client stream opened and
closed at `debug`. `--log-filter` (else `RUST_LOG`, else `info`) chooses what, in
`RUST_LOG`'s syntax (`--log-filter meshd=debug,info`), and `--log-format json`
writes one JSON object a line.
`api/meshd/examples/drone.rs` is a client written against the generated Rust stubs
only: `drone serve <socket> drone/7` serves a drone and flies the `acme.GoTo` tasks
it is offered, and `drone run <other socket> drone/7 3 -4` waits for it and sends it
there.

`api/meshd/examples/python/drone.py` is the same client in Python, with its types in
`acme.proto` next to it; it talks to the Rust one through the mesh either way round:

    pip install grpcio grpcio-tools
    python -m grpc_tools.protoc -I api/api-grpc/proto -I api/meshd/examples/python \
        --python_out=<stubs> --grpc_python_out=<stubs> mesh/v1/mesh.proto acme.proto
    PYTHONPATH=<stubs> python api/meshd/examples/python/drone.py serve <socket a> drone/7
    PYTHONPATH=<stubs> python api/meshd/examples/python/drone.py run <socket b> drone/7 3 -4

A client built on gRPC's C core, such as Python's grpcio, sends a socket path that
holds a `/` as a percent-encoded `:authority`, which meshd's HTTP/2 server refuses
(`INTERNAL`, `RST_STREAM` with error code 1); set the channel option
`grpc.default_authority` to any plain name, such as `localhost`, as drone.py does.

## Setup

Requires rustup, plus `ast-grep`, `cargo-nextest`, `cargo-deny`:

    npm install -g @ast-grep/cli        # or: cargo install --locked ast-grep
    cargo install --locked cargo-nextest cargo-deny

## Gates

    cargo xtask lint     # static gate, runs when an agent stops
    cargo xtask check    # fast gate (lint + tests but the 100-node simulations), run it before you push
    cargo xtask ci       # full gate, what CI runs on every pull request and push to main
                         # (there as ci-gate and four shares of `simulations`)

See AGENTS.md (agent instructions), docs/rules.md (every rule and its enforcer),
docs/architecture.md (crate boundaries) and docs/adr/.

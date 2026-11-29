# 0015: An application starts coordination with one call, and tests link in memory

Status: proposed, implemented. Amends ADR 0012 (how coordination-node starts, what it re-exports,
the contract crates of R-017). Independent of ADR 0014, which changes what
coordination-node offers once it runs; either can land first. Amended by ADR 0022
(`start_on` takes model's trait `Messaging`, the trait between coordination and the
messaging layer this ADR did not choose; messaging-types leaves the contract crates).

## Context

On 2026-11-27 the layers of this repository were compared with ROS 2, which puts
one interface, rmw, between its client library and the middleware and lets the
process choose an implementation of it. The comparison ended in three findings.

1. **The repository already has that interface, one layer lower.** What can be
   exchanged here is the link. mesh-link is the contract, mesh-runtime is generic
   over it, `QuinnTransport` and `Secured<R>` implement it, and only mesh-node names
   one (R-012). Between coordination and the mesh nothing is exchanged: there is one
   mesh, and coordination-node's driver calls five methods of `MeshHandle` and one
   of `Deliveries`.
2. **An application has to assemble the mesh node itself.** Since ADR 0012 it
   depends on mesh-node and on coordination-node and writes

       let mesh = mesh_node::start(config)?;
       let (parts, notices) = mesh.into_parts();
       let node = coordination_node::start(parts)?;

   ADR 0012 chose this to stop coordination-node from copying mesh-node's three
   start functions and thirteen configuration types. It solved the copying. It also
   made every application learn `NodeConfig`, `into_parts` and `MeshParts` before it
   can publish an entity, although what it has to say is data: a key, an address,
   and whom to trust.
3. **Every test above the mesh needs sockets.** coordination-node's
   `tests/three_nodes.rs` binds QUIC on loopback for all seven tests. Where binding
   is not allowed, `cargo xtask check` fails there with `Operation not permitted`.
   mesh-node's `tests/custom_link.rs` already holds a link that needs no socket, an
   in-memory radio with a range table, and its tests run under paused tokio time.
   It is test code of one crate, so nothing else can use it.

The human owner's requirement, stated in that review: an application sees
coordination-node and its high-level interface only, and can still bring its own
link and its own configuration. Names must say what a thing is responsible for.

harness/arch.toml already calls coordination-node "the coordination layer's
composition". A composition is the crate that may name concrete things, as mesh-node
is for the mesh layer. So coordination-node depending on mesh-node is right, and
what is missing is that it does not yet compose.

## Decision

### Two ways to start

    coordination_node::start(config: Config)     -> Result<Started, StartError>
    coordination_node::start_on(mesh: MeshParts) -> Result<StartedOn, StartError>

`start` is what an application calls. It builds a mesh node over QUIC with
mesh-node's defaults and starts coordination on it.

    pub struct Config {
        pub seed: [u8; 32],
        pub listen: SocketAddr,
        pub trust: Vec<NodeId>,
        pub dial: Vec<SocketAddr>,
        pub discover: bool,
    }

- `Config::new(seed, listen, trust)` gives no static dials and discovery on every
  interface, as `NodeConfig::new` does. The struct is `#[non_exhaustive]`.
- `Config` is plain data. An application that keeps its settings in a file reads
  them into it; coordination-node reads no file and no environment variable.
- `Started` carries `node_id`, `local_addr`, `handle`, `notices` and `runner`. The
  address is not an `Option`, because `start` is QUIC only.
- `StartError` gains a variant that wraps mesh-node's `StartError`.

`start_on` is today's `start` under a name that says what it does: it starts on a
mesh node the caller built. It is the way in for everything `Config` does not hold:
a link of the embedder's own with its own dial addresses (`mesh_node::start_with`,
`start_with_static`), protocol and runtime timing, a choice of interfaces. Its
result, `StartedOn`, is today's `Started`: `node_id`, `handle`, `runner`. The
caller keeps the address and the notices of the node it built (ADR 0012).

`start` is written with `start_on`, so there is one driver and one place where a
mesh node becomes a coordination node.

### What stops the copying from coming back

ADR 0012 removed three mirrored functions and thirteen re-exported types. This ADR
adds one function and five fields, and these rules keep it there:

- `Config` holds what an application must say to join a mesh, and nothing that
  tunes one. A field that has a working default in mesh-node is not added; whoever
  needs it uses `start_on`.
- There is no `start_with` in coordination-node. A link is a mesh concept, and the
  one who writes a link already programs against mesh-node's link contract.
- coordination-node re-exports from mesh-node only what its own signatures name:
  `MeshParts`, `MeshStatus`, `NodeId`, `Notices`, `Notice`, `RuntimeError`, and
  mesh-node's `StartError` as `MeshStartError`, which `StartError::Mesh` wraps.

### mesh-link-memory

The in-memory radio of `mesh/mesh-node/tests/custom_link.rs` becomes a crate,
`mesh/mesh-link-memory`, beside mesh-link-quinn.

- It implements `RawTransport` and `Beacon` over channels in one process. A shared
  table says which nodes are in range of each other and can be changed while nodes
  run. It depends on mesh-link and tokio's `sync`.
- It knows no keys. mesh-node secures each channel with the same TLS 1.3 as over
  QUIC (ADR 0009), and the real mesh-proto and mesh-runtime run on top, so a test
  over it cannot drift from the mesh the way a stand-in for the mesh would.
- mesh-node's `custom_link.rs` uses the crate in place of its own copy.
- coordination-node's tests that are about the driver move onto it: a mesh node
  from `start_with_static`, then `start_on`. The tests that are about QUIC, and one
  that goes through `start`, stay on loopback. Which test is which is settled with
  the implementation.
- An application may use it the same way to test its own code against
  `CoordinationHandle` without sockets.
- It is not a simulator: it has no seed and no modelled clock. Protocol properties
  stay in mesh-sim and coordination-sim.

### R-017

mesh-link-memory joins mesh-node, mesh-sim and mesh-types as a crate a layer above
the mesh may depend on, as a dev dependency only. `xtask arch-check` keeps a second
list for crates allowed in dev dependencies and rejects mesh-link-memory as a normal
or build dependency of a coordination crate.

harness/arch.toml: mesh-link-memory may depend on mesh-link and forbids quinn,
rustls, mesh-proto and mesh-runtime in its tree, as a concrete link does (R-012).
It does not forbid socket2: arch-check reads the features cargo unifies across the
workspace, and since mesh-link-quinn turns on tokio's `net`, every crate that uses
tokio reaches socket2 there, though mesh-link-memory asks for tokio's `sync` only.
coordination-node's entry is unchanged.

### Names

| Before | After | Why |
|--------|-------|-----|
| `coordination_node::start(MeshParts)` | `start_on(MeshParts)` | `start` is what most callers want, so it takes the short name; `_on` says a node is supplied |
| `coordination_node::Started` | `StartedOn` | it is what `start_on` returns; `Started` is what `start` returns, as mesh-node has `Started` and `StartedWith` |
| the radio in `custom_link.rs` | mesh-link-memory | a link crate is named `mesh-link-` and its medium |

### Considered and not chosen

- **A trait for the mesh between coordination-node and mesh-node** (a first draft
  of this ADR: a crate mesh-api with `Mesh`, `Incoming` and `MeshNode`). It would
  have one implementation. The trait was the method list of `MeshHandle` copied
  out, which is why no name fitted it: `Mesh` names the network, and the thing is a
  handle to one node. The exchangeable part of this repository is the link, and it
  has its trait.
- **An in-process stand-in for the whole mesh** (mesh-memory in that draft). It
  would have to be kept equal to the real mesh by a second set of tests. A link in
  memory under the real mesh needs neither.
- **coordination-node depending on mesh-runtime instead of mesh-node**, so that no
  QUIC is in its tree. That treats coordination-node as a driver. It is the
  composition, and an application's binary holds QUIC either way.
- **Passing a link and its dial addresses through coordination-node.** It makes the
  entity and task layer name `RawTransport` and `Beacon`, and brings back the
  mirrored start functions of ADR 0012.
- **A crate above coordination-node that composes both.** The application would
  still name mesh-node's types through it, or the crate would copy them. With
  `start` in coordination-node the application names one crate.
- **Reading a configuration file in the library.** The file's place and format
  belong to the process that embeds the node.

### Not decided here

- Splitting the driver out of coordination-node, which would give the coordination
  layer the same three steps as the mesh layer:

      mesh-proto         ← mesh-runtime         ← mesh-node
      coordination-proto ← coordination-runtime ← coordination-node

  Worth doing when a second composition over the same driver exists, such as the
  HTTP daemon of docs/roadmap.md.
- Building mesh-node without QUIC for an embedder that only uses `start_with`.

### Order of work

1. coordination-node: rename `start` to `start_on` and `Started` to `StartedOn`;
   add `Config`, `Started` and `start`. Its documentation example becomes the one
   call. `three_nodes.rs` follows the rename and gains one test through `start`.
2. Add mesh-link-memory from `custom_link.rs`, with its arch.toml entry.
   `custom_link.rs` uses it. No behaviour changes.
3. R-017 gains the dev-only list and its unit tests. The driver tests of
   coordination-node move onto mesh-link-memory.
4. Update docs/architecture.md, docs/rules.md and AGENTS.md. drone-mesh pins the
   new revision and either calls `start` or renames its call to `start_on`.

Each step leaves `cargo xtask ci` passing. Step 1 stands without 2 and 3.

## Consequences

- An application that uses QUIC depends on coordination-node only and starts with
  one call. It no longer sees `NodeConfig`, `into_parts` or `MeshParts`.
- An embedder with its own link depends on mesh-node as before. That is the price
  of bringing a link, and the link contract is where it belongs.
- `Config` repeats five fields of `NodeConfig`. If mesh-node changes what a node
  must be told, both change.
- The pressure to add one more field to `Config` will come. The rule above is
  prose; a review keeps it.
- The wire format, the protocol and every crate boundary but one new crate are
  unchanged. drone-mesh changes one call.
- Tests over mesh-link-memory still run TLS and wait for links and LSAs. Under
  paused tokio time, as in `custom_link.rs`, that waiting costs no wall time.
- mesh-link-memory is a product crate that only tests use. It is kept out of
  shipped dependency trees by R-017 for coordination crates and by nothing for an
  application.
- coordination-node's shipped tree still holds QUIC. Accepted: it is the
  composition.
- That mesh-link-memory opens no socket is not enforced by arch-check (see R-017
  above); its manifest and a review keep it so.

## Enforced by

- R-017 (`xtask arch-check`): mesh-link-memory is a dev dependency only above the
  mesh. New unit tests `coordination_dev_dependency_on_mesh_link_memory_passes` and
  `coordination_normal_dependency_on_mesh_link_memory_is_rejected`.
- harness/arch.toml (R-012): mesh-link-memory implements mesh-link and nothing
  above it.
- coordination-node test over `start`: two nodes started from `Config` alone
  exchange an entity.
- The compiler: `start` returns a `SocketAddr`, not an `Option`, and `start_on`
  takes a `MeshParts`, which only mesh-node makes (ADR 0012).
- mesh-node's `custom_link.rs` passing on the extracted crate shows the move changed
  nothing.
- What may go into `Config`, and that coordination-node gains no `start_with`, is
  prose.

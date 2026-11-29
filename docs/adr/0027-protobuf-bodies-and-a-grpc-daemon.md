# 0027: Bodies are protobuf, and a daemon serves entities and tasks over gRPC

Status: proposed. The owner decided on 2026-11-29 that an application in any language
uses the mesh through a local daemon and gRPC, that bodies move from CBOR to protobuf
completely, and that no compatibility with the CBOR bodies is kept. Supersedes
ADR 0014 "Bodies are derived" (the body format, the name convention, the three
compatibility rules, "an empty detail means none"). Amends ADR 0018 (the repository
ships one binary again), ADR 0010 (a fourth layer directory, `api/`) and ADR 0011
(the interface gains a raw server). Kinds as hashed names, handlers as the accept
list, cancel and the wire format of ADR 0014 stand.

## Context

An application uses the mesh by embedding coordination-node in a Rust process on its
own tokio runtime (ADR 0015, ADR 0018). An outside crate written against the
repository on 2026-11-29 ran, and showed what that costs a user:

1. Rust only. There is no process to talk to and no interface another language can
   call.
2. The application owns the runner: a node whose `Runner::run()` is not polled does
   nothing and reports nothing.
3. `Config::trust` takes `NodeId`s, and the function that turns a seed into one is in
   messaging-node, which an application is told not to name.
4. A task created before the assignee's record has arrived fails with
   `UnknownAssignee`; the caller loops.

ADR 0018 removed meshd because it knew nothing above the messaging layer, and said a
process that serves entities and tasks "gets its own ADR when a second application
needs it". ADR 0014 chose CBOR because "one language embeds it and the others go
through an adapter", and listed an IDL with a generator as what pays "when several
languages link the layer". This ADR is that case.

What the raw interface already gives (coordination-node, `CoordinationHandle`):
`publish_entity_raw`, `entities_raw`, `subscribe`, `create_task_raw`, `agent`,
`update_task`, `cancel_task`, `watch_tasks`. All of them take and return kinds and
bytes. The engine, the wire codec and the simulators never decode a body.

## Decision

### Bodies are protobuf

- Every body, spec, feedback and result the typed entry writes is one protobuf
  message (proto3 encoding). CBOR, `ciborium` and `serde` leave coordination-proto and
  coordination-node. There is one format; a kind does not say which.
- `EntityType`, `TaskType`, `TaskType::Feedback` and `TaskType::Result` require
  `prost::Message + Default`. A Rust application derives `prost::Message` or
  generates its types from a `.proto` file; it names prost as it named serde. `()`
  still serves a task without feedback or result.
- `encode_body` cannot fail. `decode_body` fails with `BodyError`, and reading still
  reports such a record as `Undecodable`.
- A name is the protobuf full name of the message, `<package>.<Message>`
  (`acme.Drone`), so a `.proto` file is the one definition every language generates
  from. The kind is still the FNV-1a 64-bit hash of the name, and the name still
  never travels.
- Compatibility across versions of a type is protobuf's: a reader ignores a field
  number it does not know; a field number is never reused or given another type; any
  other change takes a new name.
- A protobuf message whose fields all hold their defaults is zero bytes, so "an
  empty detail means none" cannot be kept. An empty body, feedback or result decodes
  as the default value: `Step::Running(F)` and `Step::Done(Outcome, R)` carry a
  value, never an `Option`. The outcome, not the presence of a result, tells how a
  task ended.

### A layer above coordination: `api/`

    api  ->  coordination  ->  model  <-  messaging

| Crate | Role | May depend on (workspace) |
|-------|------|---------------------------|
| api-grpc | The contract: `mesh/v1/mesh.proto` and the client and server stubs generated from it. No logic | — |
| meshd | The daemon: a library that implements the service over a `CoordinationHandle`, and the binary `meshd` that starts a node and serves it | api-grpc, coordination-node; messaging-node and messaging-link-memory in tests |

- What an api crate ships depends on no messaging crate, messaging-node included:
  what meshd needs from below (the seed to `NodeId` function among it)
  coordination-node re-exports. Its tests build their nodes with messaging-node over
  the in-memory link, as coordination-node's do.
- The stubs are generated when api-grpc is built, by `protox`, a protobuf compiler
  written in Rust. Neither this repository nor a user of it installs `protoc`.
- A client in another language is generated from `mesh.proto` by that language's
  own tools. This repository ships the contract, not the clients.

### The daemon

- One meshd is one node: one key, one `NodeId`. It owns the runner, so an
  application cannot forget to poll it.
- It serves gRPC on a Unix domain socket. Who may open the socket is who may use the
  node; the file's permissions are the access control. There is no TCP listener.
- It is told what `Config` holds (seed, listen address, trusted nodes, static dials,
  discovery) and the socket path, on its command line. `meshd node-id` prints the id
  of a seed, which is what the operator of another node puts in its trust list.
- meshd holds no state of its own: no types, no schema, no registry. It maps
  requests to the raw operations and never decodes a body.

### The service

Names are settled with the implementation; this is the shape.

    service Mesh {
      rpc GetNode(GetNodeRequest) returns (Node);
      rpc PublishEntity(PublishEntityRequest) returns (EntityRecord);
      rpc ListEntities(ListEntitiesRequest) returns (ListEntitiesResponse);
      rpc Subscribe(SubscribeRequest) returns (stream EntityEvent);
      rpc RunTask(RunTaskRequest) returns (stream Task);
      rpc CancelTask(CancelTaskRequest) returns (Task);
      rpc Serve(stream ServeRequest) returns (stream ServeEvent);
    }

- **Types are names in, kinds and names out.** A request names a type by its string
  and meshd hashes it, so no client implements the hash. A record carries the kind,
  a number. A call that reads (`Subscribe`, `ListEntities`, `Serve`) lists the names
  the client knows, and meshd fills in the name of each record whose kind is one of
  them; any other record arrives with its kind and an empty name. The client matches
  on the name and decodes the bytes itself.
- **`Subscribe`** takes a pattern over entity ids, as the handle does: the records
  held, then each change and expiry. The pattern is released when the stream ends.
  What a slow reader missed is counted in the stream, as `Subscription::skipped`.
- **`RunTask`** is the task client of ADR 0014 as one call: it subscribes to the
  assignee, waits until a record of it accepts the task's type, creates the task,
  and streams the task at each change until DONE. The caller bounds the wait with
  the call's deadline. Ending the stream does not cancel the task; `CancelTask` asks.
- **`Serve`** is a served entity as one stream. The client opens it with the
  entity's id, its type and the task types it accepts, then sends publishes of the
  body and updates of the tasks it was offered; meshd sends each offered task and
  each cancel request. When the stream ends, for any reason, the entity is no longer
  served: the tasks the client held end failed, and the entity is published once
  more accepting nothing, exactly as when `Tasks` is dropped (ADR 0014).
- `PublishEntity` publishes an entity that accepts nothing.
- An error is a gRPC status whose code follows the cause (`NOT_FOUND` for an unknown
  task, `FAILED_PRECONDITION` for an invalid transition, `RESOURCE_EXHAUSTED` for the
  65th pattern, `UNAVAILABLE` once the node has stopped), with the engine's error in
  the message.

### A raw server in coordination-node

`Serve` needs what the typed server has and the raw interface lacks: tasks offered
per entity rather than per node, and the release when the server goes away.

- coordination-node gains a server over kinds and bytes: open it for an entity id
  and a list of task kinds, take its offers and cancel requests, update its tasks,
  publish its entity. Dropping it releases the entity as dropping `Tasks` does.
- The typed `ServeBuilder` keeps its interface. `agent()` stays.
- coordination-node re-exports `node_id`.

### What the implementation decided

- **`RunTask` waits before it answers.** The wait for the assignee is inside the
  call, so the call's deadline bounds it and a failure is the call's status.
  `RunTaskRequest.wait_ms` bounds it too and ends it with `DEADLINE_EXCEEDED`.
  Without either the call waits as `TaskClient::ready` does, without end.
- **`Serve` answers every request.** The first event is `opened`. A publish or an
  update carries an id the client chose and is answered in order with `published`,
  `updated` or `refused`, which holds a status code and the engine's error. A
  refusal does not end the stream. Only a first message that is not an open, a
  second open or an empty message end it, with `INVALID_ARGUMENT`.
- **A server updates the tasks of its own entity only.** The check is in the node's
  loop, so the typed server goes through it as well.
- **`Subscribe` says when the snapshot ends** (`synced`), and reports what a slow
  reader missed as `skipped` with a count, before the next event.
- **Names are filled in from the call itself as well:** the type a `PublishEntity`,
  a `Serve` or a `RunTask` names is known to that call without being listed.
- **Fields.** A lifetime is milliseconds in a `uint64`. A node id is 32 bytes and a
  task id 16; hexadecimal appears on the command line only. A kind is a `fixed64`.
- **The error table grew:** `INVALID_ARGUMENT` for malformed input and a body too
  large, `NOT_FOUND` for an unknown assignee, `FAILED_PRECONDITION` for a kind not
  accepted, a task that ended and one owned elsewhere, `ALREADY_EXISTS` for an
  entity already served.
- **coordination-node gained a raw task client** beside the raw server
  (`task_client_raw`: `ready`, `create`, and a task followed as `TaskView`s), which
  is `RunTask`. The typed server and client are built on the raw ones.
- **The stubs have no transport.** api-grpc is generated without tonic's channel,
  so a Rust client that does not want hyper is not handed it; one that does builds
  an `Endpoint` for `unix:<path>`.
- **A client on gRPC's C core has to name an authority.** It sends a socket path
  that holds a `/` percent-encoded as `:authority`, and the `http` crate under tonic
  refuses a `%` there, before any code of meshd runs: every call ends `INTERNAL`.
  Found by running the Python example. The channel option `grpc.default_authority`
  avoids it; mesh.proto and README.md say so. Nothing in meshd can accept such a
  request today, so each such client carries the option until tonic's stack does,
  or until meshd listens some other way.
- **meshd sets no permissions on its socket;** the umask of the process does. It
  refuses to start on a path that exists and removes the socket when it stops.
- **meshd stops at once** on SIGINT or SIGTERM. Waiting for the open streams would
  wait for a `Subscribe` that never ends.
- The two-node tests of meshd run in real time, on real sockets, with the fast
  timing of the in-memory link.

### Considered and not chosen

- **Bindings through a C interface** (UniFFI, PyO3, napi-rs). No extra process. Each
  language needs its own build and its own packages, tokio has to be joined to each
  language's event loop, and the generic typed entry cannot cross the boundary, so
  the raw operations would be the interface there too. Worth taking up for a device
  that can hold one process.
- **HTTP and SSE with JSON**, as drone-mesh's own daemon. Every language has a
  client, but each one is written by hand, and bodies are bytes: base64 in JSON. A
  gateway can be put in front of the gRPC service if a browser needs one.
- **Keeping CBOR and letting clients choose a format per kind.** Every reader and
  tool then knows two formats, which ADR 0014 already refused.
- **Keeping CBOR and writing types by hand in each language.** Two definitions of
  one type that nothing compares.
- **A type registry in meshd**, so it could validate or print bodies. meshd would
  then have to be restarted, or told, for every new type; "payloads are opaque"
  would end at the daemon.
- **`Option` results with a presence byte in front of the body.** It keeps "none"
  apart from "default", and makes every body something other than the message a
  `.proto` file describes.
- **The name in every envelope**, so a client could match without declaring names.
  Refused in ADR 0014 for its cost per publish; that has not changed.
- **A TCP listener with tokens or mutual TLS.** A second system of identities beside
  the mesh's. A remote application runs its own meshd and joins the mesh.
- **Three crates** (contract, service, binary). The service has one user. meshd's
  library is the service; it splits when a second binary embeds it.
- **Checking the generated stubs in.** They carry comments and `allow` attributes
  that R-020 and R-006 refuse in product code, and they drift from the `.proto`.

### Not decided here

- Logging. R-019 keeps subscribers out of every product crate, and meshd is one. It
  emits through `tracing` like the crates below it and installs nothing, so today it
  prints nothing but the error it exits with. An exemption for the binary, or a
  subscriber chosen at build time, is the next ADR that touches it.
- Client packages for Python, TypeScript or Go, with typed wrappers over the
  generated stubs.
- A configuration file, a service unit, and how a seed is stored.
- A schema registry or `GetTypeDescription` (ADR 0014, Not decided here).
- A prefix per entity type, so that reading by type is a prefix subscription
  (ADR 0014, Not decided here). Until then an application chooses ids such as
  `drone/7` and subscribes to `drone/**`.
- Windows, which has no Unix domain socket path that tonic serves today.

## Consequences

- An application in any language with a gRPC generator publishes, subscribes, runs
  and serves tasks without Rust, tokio, a runner or a key.
- Every operation of such an application crosses a local socket, and meshd is a
  second process to start, supervise and upgrade with the node.
- `Accepts<T>` is checked by the compiler in Rust only. Through meshd, `RunTask` for
  a type the assignee does not accept waits for a record that accepts it, until the
  call's deadline or `wait_ms`: the same wait as for an assignee not yet heard.
- An application that reads through meshd holds the table from name to type, and a
  record of a type it did not declare is a number to it.
- A result or feedback whose fields are all default cannot be told from none. A
  type that must say "nothing yet" says it in a field.
- Bodies lose their field names: a body cannot be printed without its `.proto`.
  They also get smaller, which ADR 0014 counted as about 75 bytes against 30 for six
  short fields.
- All nodes of a mesh change together, and drone-mesh's bodies change with them. A
  CBOR body read as protobuf fails to decode or, worse, decodes as something else:
  nothing in an envelope says which format a body has.
- coordination-proto depends on prost instead of serde and ciborium. It stays pure
  only while prost brings no crate its arch entry forbids.
- The workspace gains tonic, prost, protox and what they bring, among them hyper and
  h2, in the api crates only. cargo-deny checks their licences.
- The repository ships a binary again and has to keep it working: meshd follows
  every change of the raw interface, which is what ADR 0018 removed the first meshd
  to avoid. This one is tested.
- `Step` no longer holds an `Option`; every Rust reader of a typed task changes.

## Enforced by

- The compiler: the traits require `prost::Message`; `encode_body` returns bytes,
  not a `Result`; `Step` holds values.
- R-014 and R-017 (`xtask arch-check`, harness/arch.toml): `api` is the highest
  layer, api-grpc depends on no workspace crate, meshd on api-grpc and
  coordination-node only.
- R-020 (ast-grep): the comment rules cover `api/`.
- coordination-proto `tests/body.rs`: golden bytes of a sample body, so an upgrade
  of prost cannot change the format unseen; the compatibility rules; empty bytes
  decode as the default.
- By hand, not by a gate: `api/meshd/examples/python/drone.py` against two meshd
  processes, with the Rust example on either side, on 2026-11-29 (grpcio 1.85.4).
- meshd's tests: two nodes in one process over the in-memory link, each behind its
  own service on a Unix socket, driven through the generated client.
- That meshd holds no types and decodes no body, the name convention and the
  compatibility rules are prose.

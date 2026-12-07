# meshd-client

A Python client of meshd, the daemon that serves one node of a mesh over gRPC on a
Unix domain socket. It holds the stubs generated from `mesh/v1/mesh.proto` (as
`mesh.v1.mesh_pb2` and `mesh.v1.mesh_pb2_grpc`) and `meshd_client.connect`, which
opens the channel meshd needs.

An application shares state by publishing entities and subscribing to them. One
device publishes a reading, kept for 15 seconds by the nodes that receive it:

    from google.protobuf.wrappers_pb2 import DoubleValue
    from meshd_client import connect

    with connect() as mesh:
        mesh.publish("sensor/warehouse-1", DoubleValue(value=23.4), ttl=15)

Another reads every sensor's reading as it changes:

    with connect() as mesh:
        with mesh.subscribe("sensor/**", DoubleValue) as events:
            for event in events:
                if event.kind == "changed":
                    print(event.id, event.value.value)

An event's `kind` is `changed`, `deleted`, `expired`, `synced` (every entity the
node held when the subscription opened has been told) or `skipped` (the reader fell
behind and `count` events were dropped). Nothing is sent again, so a publisher
publishes again before the ttl runs out to keep its entity alive. Leaving the
`with` block, or `close()`, ends the subscription and its loop.

## The socket

`connect()` opens the first of:

1. the path it is given, `connect("/path/to/meshd.sock")`;
2. the path the environment variable `MESHD_SOCKET` names, if it is set and not empty;
3. `/run/meshd/meshd.sock` (`meshd_client.DEFAULT_SOCKET`), where the systemd
   service of meshd serves.

The socket is open to the group `meshd` only, so the user an application runs as
must be in it: `sudo usermod -aG meshd <user>`, then log in again, or
`SupplementaryGroups=meshd` in the application's own systemd unit.

## Everything else

Every call of mesh.proto is a method of what `connect` returns; the comments of
`mesh/v1/mesh.proto`, installed beside the stubs, say what each does. `pb` holds
its messages. The types of an application are its own protobuf messages, generated
with its own tools: `type_name(Drone)` is the name meshd is told, and a body is
`drone.SerializeToString()`. `meshd_client.channel(path, asyncio=True)` is a
`grpc.aio` channel for `meshd_client.MeshStub`.

The stubs are generated when the package is built, from the contract of the same
version of the repository, so a wheel requires the grpcio and protobuf of the
grpcio-tools that built it or newer. Building needs no `protoc`.

    cargo xtask client-python     # builds, installs and tests it against a meshd built here

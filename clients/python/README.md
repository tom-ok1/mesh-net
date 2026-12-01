# meshd-client

A Python client of meshd, the daemon that serves one node of a mesh over gRPC on a
Unix domain socket. It holds the stubs generated from `mesh/v1/mesh.proto` (as
`mesh.v1.mesh_pb2` and `mesh.v1.mesh_pb2_grpc`) and `meshd_client.connect`, which
opens the channel meshd needs.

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

Every call of mesh.proto is a method of what `connect` returns; the comments of
`mesh/v1/mesh.proto`, installed beside the stubs, say what each does. The types of
an application are its own protobuf messages, generated with its own tools.
`meshd_client.channel(path, asyncio=True)` is a `grpc.aio` channel for
`meshd_client.MeshStub`.

The stubs are generated when the package is built, from the contract of the same
version of the repository, so a wheel requires the grpcio and protobuf of the
grpcio-tools that built it or newer. Building needs no `protoc`.

    cargo xtask client-python     # builds, installs and tests it against a meshd built here

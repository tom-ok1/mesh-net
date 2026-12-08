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

## asyncio

`meshd_client.aio` takes and returns the application's protobuf classes: it names
the types to meshd, encodes and decodes the bodies, and runs the Serve stream.
Durations are seconds.

    import asyncio
    from meshd_client.aio import Changed, TaskCancelled, connect
    from acme_pb2 import Arrived, Drone, GoTo, Progress

    async def go_to(task, goto):                 # one handler per task type
        await task.progress(Progress(percent=50))
        if task.cancel_requested:
            raise TaskCancelled()                # ends it cancelled
        return Arrived(x=goto.x, y=goto.y)       # ends it OK with this result

    async def serve_drone():
        async with connect("/run/meshd/meshd.sock") as mesh:
            async with mesh.serve("drone/7", Drone, {GoTo: go_to}) as serving:
                while True:                      # publish again, well inside the ttl
                    await serving.publish(Drone(name="drone/7"), ttl=5)
                    await asyncio.sleep(1)

    async def fly():
        async with connect("/run/meshd/meshd.sock") as mesh:
            async with mesh.subscribe("drone/**", Drone) as events:
                async for event in events:
                    if isinstance(event, Changed):
                        print(event.record.id, event.record.value)
                        break
            run = await mesh.run_task("drone/7", GoTo(x=1, y=2), entity=Drone, ttl=30,
                                      wait=10, feedback=Progress, result=Arrived)
            async for status in run:
                print(status.state, status.detail)
            print(await run.result())

A subscription yields `Changed`, `Deleted`, `Expired`, `Synced` and `Skipped`; a
record whose type was not among the classes given has `type` and `value` None, and so
does one whose body does not decode as its class, with a warning to the logger
`meshd_client`. A task's `spec` and `detail` stay bytes the same way. `feedback` is the
one class of a task's progress, or None. A handler that raises anything else fails its
task, and the exception is logged to `meshd_client`; a task whose end meshd refuses,
such as a result too large for the mesh, fails. A subscription and a task's run end
on leaving their `async with` block, or on `close()`. `mesh.stub` is the generated stub, for what the module does not wrap.

Every error of meshd is a `MeshError` with its `code` and `message`, raised as the
subclass of its code, for the causes the Errors section of `mesh.proto` lists:
`InvalidArgument`, `OutOfRange`, `NotFound`, `FailedPrecondition`, `AlreadyExists`,
`ResourceExhausted`, `DeadlineExceeded` or `Unavailable`. A request over gRPC's 4 MiB
message limit is `OutOfRange`; a response over it, such as a long list of large
records, is `ResourceExhausted`. A publish or update that the Serve stream refuses
raises the same, and the stream goes on, except `OutOfRange`, which ends it: leaving
its `async with` block raises it again.
`run.result()` raises `TaskFailed` (with its `cause`) or `TaskCancelled`, both a
`TaskError` holding the task.

The stubs are generated when the package is built, from the contract of the same
version of the repository, so a wheel requires the grpcio and protobuf of the
grpcio-tools that built it or newer. Building needs no `protoc`.

    cargo xtask client-python     # builds, installs and tests it against a meshd built here

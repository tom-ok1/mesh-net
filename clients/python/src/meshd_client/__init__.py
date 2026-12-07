"""A client of meshd, the daemon that serves one node of a mesh over gRPC on a
Unix domain socket.

    from google.protobuf.wrappers_pb2 import DoubleValue
    from meshd_client import connect

    with connect() as mesh:
        mesh.publish("sensor/warehouse-1", DoubleValue(value=23.4), ttl=15)
        with mesh.subscribe("sensor/**", DoubleValue) as events:
            for event in events:
                if event.kind == "changed":
                    print(event.id, event.value.value)

`connect` opens the socket its argument names, else the one the environment
variable MESHD_SOCKET names, else DEFAULT_SOCKET, where the systemd service of
meshd serves. What it returns is also the stub of the service `mesh.v1.Mesh`,
so every call of mesh.proto is a method of it, and `pb` holds the messages of
mesh.proto. The types of an application are its own protobuf messages:
`type_name(Drone)` is the name meshd is told, and a body is
`drone.SerializeToString()`.
"""

import math
import os
from dataclasses import dataclass
from typing import Any, Optional
from urllib.parse import quote

import grpc
from grpc import aio
from mesh.v1 import mesh_pb2 as pb
from mesh.v1.mesh_pb2_grpc import MeshStub

__all__ = [
    "DEFAULT_SOCKET",
    "Event",
    "Mesh",
    "MeshStub",
    "Subscription",
    "channel",
    "connect",
    "pb",
    "type_name",
]

DEFAULT_SOCKET = "/run/meshd/meshd.sock"

_AUTHORITY = ("grpc.default_authority", "localhost")


def channel(socket_path, *, asyncio=False, options=()):
    """A gRPC channel to the meshd that serves on `socket_path`.

    It names an authority: without one gRPC sends the socket's path as the
    request's authority, which meshd's HTTP/2 server refuses, and every call ends
    INTERNAL. With `asyncio=True` the channel is a `grpc.aio` one, for
    `MeshStub(channel)` in a coroutine. gRPC reads its target as a URI, so the
    path is percent-encoded here: one that holds `?`, `#` or `%41` is the file of
    that name and no other.
    """
    target = "unix:" + quote(os.fspath(socket_path), safe="/")
    options = [_AUTHORITY, *options]
    if asyncio:
        return aio.insecure_channel(target, options=options)
    return grpc.insecure_channel(target, options=options)


@dataclass(frozen=True)
class Event:
    """What a subscription tells, one of:

    - "changed": `record` is the entity as it is now; `value` is its body decoded,
      if its type is the subscription's.
    - "deleted": `record` is the deletion its owner published.
    - "expired": the node forgot the entity `id`, last published by `owner`.
    - "synced": every entity held when the subscription opened has been told;
      what follows is change. Told once.
    - "skipped": the reader fell behind and `count` events were dropped.

    A field that does not apply to the kind is None.
    """

    kind: str
    id: Optional[str] = None
    owner: Optional[int] = None
    version: Optional[int] = None
    value: Any = None
    count: Optional[int] = None
    record: Optional[pb.EntityRecord] = None


def _event(message, message_type):
    kind = message.WhichOneof("event")
    if kind == "changed":
        record = message.changed
        if not record.live:
            return Event("deleted", record.id, record.owner, record.version, record=record)
        value = None
        if record.type_name == type_name(message_type):
            value = message_type.FromString(record.body)
        return Event("changed", record.id, record.owner, record.version, value, record=record)
    if kind == "expired":
        return Event("expired", message.expired.id, message.expired.owner)
    if kind == "skipped":
        return Event("skipped", count=message.skipped.count)
    if kind == "synced":
        return Event("synced")
    return None


class Subscription:
    """The events of the entities whose ids a pattern matches, as `Event` values:
    first the entities the node holds, then "synced", then each change, for as
    long as it is open. `close`, or leaving the `with` block, ends it and with it
    the iteration, from any thread."""

    def __init__(self, call, message_type):
        self._call = call
        self._message_type = message_type
        self._closed = False

    def close(self):
        self._closed = True
        self._call.cancel()

    def __enter__(self):
        return self

    def __exit__(self, *_):
        self.close()

    def __iter__(self):
        return self

    def __next__(self):
        while True:
            try:
                message = next(self._call)
            except grpc.RpcError:
                if self._closed:
                    raise StopIteration from None
                raise
            event = _event(message, self._message_type)
            if event is not None:
                return event


class Mesh(MeshStub):
    """The stub of `mesh.v1.Mesh` on a channel of its own, closed with it."""

    def __init__(self, socket_path, *, options=()):
        self.socket_path = os.fspath(socket_path)
        self.channel = channel(socket_path, options=options)
        super().__init__(self.channel)

    def publish(self, entity_id, message, *, ttl):
        """Publishes `message` as the entity `entity_id`, kept `ttl` seconds by
        the nodes that receive it, and returns the record of it. Nothing is sent
        again: publish again before `ttl` runs out to keep it alive."""
        if not 0 < ttl < math.inf:
            raise ValueError(f"ttl is {ttl!r}; it must be a positive number of seconds")
        name = type_name(message)
        return self.PublishEntity(pb.PublishEntityRequest(
            id=entity_id, type=name, lifetime_ms=max(1, round(ttl * 1000)),
            body=message.SerializeToString(), known_types=[name]))

    def subscribe(self, pattern, message_type):
        """The `Subscription` to the entities whose ids `pattern` matches, such as
        "sensor/7" or "sensor/**", their bodies decoded as `message_type`."""
        request = pb.SubscribeRequest(pattern=pattern, known_types=[type_name(message_type)])
        return Subscription(self.Subscribe(request), message_type)

    def close(self):
        self.channel.close()

    def __enter__(self):
        return self

    def __exit__(self, *_):
        self.close()


def connect(socket_path=None, *, options=()):
    """The node behind the meshd that serves on `socket_path`, else on the socket
    the environment variable MESHD_SOCKET names, else on DEFAULT_SOCKET.

    Nothing is sent until the first call; a meshd that is not there fails that
    call with UNAVAILABLE.
    """
    if socket_path is None:
        socket_path = os.environ.get("MESHD_SOCKET") or DEFAULT_SOCKET
    return Mesh(socket_path, options=options)


def type_name(message):
    """The name of an application's type: the full name of its protobuf message,
    given the class or a value of it."""
    return message.DESCRIPTOR.full_name

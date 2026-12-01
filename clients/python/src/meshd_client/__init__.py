"""A client of meshd, the daemon that serves one node of a mesh over gRPC on a
Unix domain socket.

    from meshd_client import connect, pb

    with connect("/run/meshd/meshd.sock") as mesh:
        print(mesh.GetNode(pb.GetNodeRequest()).id)

`connect` returns the generated stub of the service `mesh.v1.Mesh`, so every call
of mesh.proto is a method of it, and `pb` holds the messages of mesh.proto. The
types of an application are its own protobuf messages: `type_name(Drone)` is the
name meshd is told, and a body is `drone.SerializeToString()`.
"""

import os
from urllib.parse import quote

import grpc
from grpc import aio
from mesh.v1 import mesh_pb2 as pb
from mesh.v1.mesh_pb2_grpc import MeshStub

__all__ = ["Mesh", "MeshStub", "channel", "connect", "pb", "type_name"]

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


class Mesh(MeshStub):
    """The stub of `mesh.v1.Mesh` on a channel of its own, closed with it."""

    def __init__(self, socket_path, *, options=()):
        self.channel = channel(socket_path, options=options)
        super().__init__(self.channel)

    def close(self):
        self.channel.close()

    def __enter__(self):
        return self

    def __exit__(self, *_):
        self.close()


def connect(socket_path, *, options=()):
    """The node behind the meshd that serves on `socket_path`.

    Nothing is sent until the first call; a meshd that is not there fails that
    call with UNAVAILABLE.
    """
    return Mesh(socket_path, options=options)


def type_name(message):
    """The name of an application's type: the full name of its protobuf message,
    given the class or a value of it."""
    return message.DESCRIPTOR.full_name

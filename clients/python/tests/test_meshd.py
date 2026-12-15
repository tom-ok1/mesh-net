"""The installed package against real meshd processes.

Bodies are the well-known wrapper messages of protobuf: to meshd a type is a
name and a body is bytes, so the tests need no types of their own.
"""

import asyncio
import queue
import threading

import grpc
import pytest
from google.protobuf.wrappers_pb2 import Int32Value, StringValue

import meshd_client
from meshd_client import connect, pb, type_name

NOTE = type_name(StringValue)
COUNT_TO = type_name(Int32Value)
WITHIN_S = 20


def test_the_stubs_are_the_ones_of_the_contract():
    from mesh.v1 import mesh_pb2, mesh_pb2_grpc

    assert pb is mesh_pb2
    assert meshd_client.MeshStub is mesh_pb2_grpc.MeshStub
    assert pb.DESCRIPTOR.name == "mesh/v1/mesh.proto"
    assert pb.DESCRIPTOR.services_by_name["Mesh"].full_name == "mesh.v1.Mesh"
    assert NOTE == "google.protobuf.StringValue"
    assert type_name(StringValue(value="a value")) == NOTE


def test_connect_reaches_the_node_whose_seed_meshd_holds(meshd):
    with connect(meshd.socket) as mesh:
        node = mesh.GetNode(pb.GetNodeRequest(), timeout=WITHIN_S)
    assert node.id == meshd.node_id


def test_connect_takes_the_path_as_text_and_relative(meshd, monkeypatch):
    monkeypatch.chdir(meshd.socket.parent)
    with connect(meshd.socket.name) as mesh:
        assert mesh.GetNode(pb.GetNodeRequest(), timeout=WITHIN_S).id == meshd.node_id


@pytest.mark.parametrize("odd", ["a?b", "a#b", "a%41b", "a b", "ü"])
def test_connect_reaches_a_socket_whose_path_a_uri_would_read_otherwise(daemons, tmp_path, odd):
    directory = tmp_path / odd
    directory.mkdir()
    meshd = daemons("odd", directory).start()
    for path in (meshd.socket, str(meshd.socket)):
        with connect(path) as mesh:
            assert mesh.GetNode(pb.GetNodeRequest(), timeout=WITHIN_S).id == meshd.node_id


def test_a_channel_without_the_authority_is_refused_which_is_why_connect_names_one(meshd):
    with grpc.insecure_channel(f"unix:{meshd.socket}") as bare:
        with pytest.raises(grpc.RpcError) as refused:
            meshd_client.MeshStub(bare).GetNode(pb.GetNodeRequest(), timeout=WITHIN_S)
    assert refused.value.code() == grpc.StatusCode.INTERNAL


def test_an_asyncio_channel_reaches_the_node(meshd):
    async def node_id():
        async with meshd_client.channel(meshd.socket, asyncio=True) as channel:
            node = await meshd_client.MeshStub(channel).GetNode(pb.GetNodeRequest(), timeout=WITHIN_S)
            return node.id

    assert asyncio.run(node_id()) == meshd.node_id


def test_no_meshd_on_the_socket_is_unavailable(tmp_path):
    with connect(tmp_path / "absent.sock") as mesh:
        with pytest.raises(grpc.RpcError) as failed:
            mesh.GetNode(pb.GetNodeRequest(), timeout=WITHIN_S)
    assert failed.value.code() == grpc.StatusCode.UNAVAILABLE


def test_an_entity_published_is_listed_and_subscribed_to(meshd):
    with connect(meshd.socket) as mesh:
        body = StringValue(value="hello").SerializeToString()
        published = mesh.PublishEntity(
            pb.PublishEntityRequest(id="note/1", type=NOTE, lifetime_ms=60_000, body=body),
            timeout=WITHIN_S)
        assert (published.id, published.type_name, published.owner) == ("note/1", NOTE, meshd.node_id)

        listed = mesh.ListEntities(
            pb.ListEntitiesRequest(pattern="note/**", known_types=[NOTE]), timeout=WITHIN_S)
        assert [StringValue.FromString(r.body).value for r in listed.records] == ["hello"]

        events = mesh.Subscribe(pb.SubscribeRequest(pattern="note/**", known_types=[NOTE]), timeout=WITHIN_S)
        first, second = next(events), next(events)
        events.cancel()
        assert first.changed.id == "note/1" and first.changed.type_name == NOTE
        assert second.WhichOneof("event") == "synced"


class Counter:
    """Serves an entity, a note that answers each task with the number after the
    one it was asked for. Nothing is retransmitted, so it publishes its record
    again and again for the readers that subscribe later."""

    def __init__(self, mesh, entity_id):
        self.requests = queue.Queue()
        self.request_ids = iter(range(1, 2**32))
        self.opened = threading.Event()
        self.closed = threading.Event()
        self.failure = None
        self.requests.put(pb.ServeRequest(
            open=pb.Open(entity_id=entity_id, entity_type=NOTE, task_types=[COUNT_TO])))
        self.events = mesh.Serve(iter(self.requests.get, None))
        self.threads = [threading.Thread(target=run, daemon=True) for run in (self.answer, self.publish)]

    def __enter__(self):
        for thread in self.threads:
            thread.start()
        assert self.opened.wait(WITHIN_S), "Serve did not open"
        return self

    def __exit__(self, *_):
        self.closed.set()
        self.events.cancel()
        for thread in self.threads:
            thread.join(WITHIN_S)
        assert self.failure is None, self.failure

    def publish(self):
        self.opened.wait(WITHIN_S)
        while not self.closed.wait(0.2):
            self.requests.put(pb.ServeRequest(publish=pb.Publish(
                request_id=next(self.request_ids), lifetime_ms=60_000,
                body=StringValue(value="counter").SerializeToString())))

    def answer(self):
        try:
            for event in self.events:
                kind = event.WhichOneof("event")
                if kind == "opened":
                    self.opened.set()
                elif kind == "offered":
                    self.requests.put(pb.ServeRequest(update=pb.Update(
                        request_id=next(self.request_ids), task_id=event.offered.id,
                        state=pb.TASK_STATE_RUNNING)))
                elif kind == "updated" and event.updated.task.state == pb.TASK_STATE_RUNNING:
                    asked = Int32Value.FromString(event.updated.task.spec).value
                    self.requests.put(pb.ServeRequest(update=pb.Update(
                        request_id=next(self.request_ids), task_id=event.updated.task.id,
                        state=pb.TASK_STATE_DONE, outcome=pb.OUTCOME_OK,
                        detail=Int32Value(value=asked + 1).SerializeToString())))
                elif kind == "refused":
                    self.failure = event.refused
        except grpc.RpcError as ended:
            if ended.code() != grpc.StatusCode.CANCELLED:
                self.failure = ended


def test_a_task_runs_from_one_node_on_an_entity_served_at_another(daemons):
    a, b = daemons("a"), daemons("b")
    a.start()
    b.start(dial=[a])

    with connect(a.socket) as server, connect(b.socket) as client, Counter(server, "counter/1"):
        steps = list(client.RunTask(
            pb.RunTaskRequest(
                assignee="counter/1", task_type=COUNT_TO, entity_type=NOTE, lifetime_ms=30_000,
                spec=Int32Value(value=41).SerializeToString(), wait_ms=WITHIN_S * 1000),
            timeout=2 * WITHIN_S))

        done = steps[-1]
        assert (done.state, done.outcome) == (pb.TASK_STATE_DONE, pb.OUTCOME_OK), steps
        assert Int32Value.FromString(done.detail).value == 42
        assert done.type_name == COUNT_TO
        assert done.owner == a.node_id and done.author == b.node_id



def test_owner_crash_recovers_running_and_committed_result(daemons):
    owner = daemons("recover").start()
    task_id = bytes(range(16))
    query = pb.WatchTaskRequest(owner=owner.node_id, task_id=task_id)

    def crash_and_restart(name):
        owner.process.kill()
        owner.process.wait(timeout=10)
        owner.socket = owner.socket.with_name(name + ".sock")
        owner.admin_socket = owner.admin_socket.with_name(name + "-admin.sock")
        owner.start()

    def serve(client):
        requests = queue.Queue()
        requests.put(pb.ServeRequest(open=pb.Open(
            entity_id="counter/1", entity_type=NOTE, task_types=[COUNT_TO])))
        events = client.Serve(iter(requests.get, None), timeout=WITHIN_S)
        assert next(events).HasField("opened")
        return requests, events

    with connect(owner.socket) as client:
        requests, events = serve(client)
        requests.put(pb.ServeRequest(publish=pb.Publish(request_id=1, lifetime_ms=60_000)))
        assert next(events).HasField("published")
        steps = client.RunTask(pb.RunTaskRequest(
            task_id=task_id, assignee="counter/1", task_type=COUNT_TO, lifetime_ms=30_000,
            wait_ms=10_000), timeout=WITHIN_S)
        assert next(steps).state == pb.TASK_STATE_PENDING
        assert next(events).offered.id == task_id
        requests.put(pb.ServeRequest(update=pb.Update(
            request_id=2, task_id=task_id, state=pb.TASK_STATE_RUNNING)))
        assert next(events).updated.task.state == pb.TASK_STATE_RUNNING
        crash_and_restart("running")
        requests.put(None)

    with connect(owner.socket) as client:
        requests, events = serve(client)
        recovered = next(events).recover
        assert (recovered.id, recovered.state) == (task_id, pb.TASK_STATE_RUNNING)
        requests.put(pb.ServeRequest(update=pb.Update(
            request_id=3, task_id=task_id, state=pb.TASK_STATE_DONE, outcome=pb.OUTCOME_OK,
            detail=Int32Value(value=42).SerializeToString())))
        result = next(events).updated.task
        assert result.outcome == pb.OUTCOME_OK
        crash_and_restart("done")
        requests.put(None)

    with connect(owner.socket) as client:
        query.known_types.append(COUNT_TO)
        assert client.GetTask(query, timeout=WITHIN_S) == result

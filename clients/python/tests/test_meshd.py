"""The installed package against real meshd processes.

Bodies are the well-known wrapper messages of protobuf: to meshd a type is a
name and a body is bytes, so the tests need no types of their own.
"""

import asyncio
import queue
import threading

import grpc
import pytest
from google.protobuf.wrappers_pb2 import DoubleValue, Int32Value, StringValue

import meshd_client
from meshd_client import DEFAULT_SOCKET, connect, pb, type_name

NOTE = type_name(StringValue)
READING = type_name(DoubleValue)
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


def test_connect_without_a_path_reaches_the_meshd_that_MESHD_SOCKET_names(meshd, monkeypatch, tmp_path):
    monkeypatch.setenv("MESHD_SOCKET", str(meshd.socket))
    with connect() as mesh:
        assert mesh.socket_path == str(meshd.socket)
        assert mesh.GetNode(pb.GetNodeRequest(), timeout=WITHIN_S).id == meshd.node_id
    with connect(tmp_path / "named.sock") as mesh:
        assert mesh.socket_path == str(tmp_path / "named.sock")


@pytest.mark.parametrize("unset", [None, ""])
def test_connect_without_a_path_or_MESHD_SOCKET_opens_the_socket_of_the_service(monkeypatch, unset):
    if unset is None:
        monkeypatch.delenv("MESHD_SOCKET", raising=False)
    else:
        monkeypatch.setenv("MESHD_SOCKET", unset)
    with connect() as mesh:
        assert mesh.socket_path == DEFAULT_SOCKET == "/run/meshd/meshd.sock"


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


def test_publish_returns_the_record_kept_for_the_ttl_in_milliseconds(meshd):
    with connect(meshd.socket) as mesh:
        record = mesh.publish("sensor/1", DoubleValue(value=1.5), ttl=15)
        assert (record.id, record.type_name, record.owner, record.live) == ("sensor/1", READING, meshd.node_id, True)
        assert record.lifetime_ms == 15_000
        assert DoubleValue.FromString(record.body).value == 1.5
        assert mesh.publish("sensor/1", DoubleValue(value=1.5), ttl=0.2).lifetime_ms == 200
        assert mesh.publish("sensor/1", DoubleValue(value=1.5), ttl=0.0001).lifetime_ms == 1


@pytest.mark.parametrize("ttl", [0, 0.0, -1, -0.5, float("nan"), float("inf")])
def test_publish_refuses_a_ttl_that_is_not_a_positive_number_of_seconds(ttl, tmp_path):
    with connect(tmp_path / "absent.sock") as mesh:
        with pytest.raises(ValueError):
            mesh.publish("sensor/1", DoubleValue(value=1.5), ttl=ttl)


def test_leaving_the_subscription_ends_its_iteration(meshd):
    with connect(meshd.socket) as mesh:
        with mesh.subscribe("sensor/**", DoubleValue) as events:
            assert next(events).kind == "synced"
        assert list(events) == []


def test_closing_a_subscription_from_another_thread_ends_the_loop_that_reads_it(meshd):
    with connect(meshd.socket) as mesh:
        events = mesh.subscribe("sensor/**", DoubleValue)
        closer = threading.Timer(0.5, events.close)
        closer.start()
        assert [event.kind for event in events] == ["synced"]
        closer.join()


def test_an_entity_of_another_type_than_the_subscriptions_has_no_value(meshd):
    with connect(meshd.socket) as mesh:
        mesh.publish("sensor/1", StringValue(value="not a reading"), ttl=15)
        with mesh.subscribe("sensor/**", DoubleValue) as events:
            changed, synced = next(events), next(events)
    assert (changed.kind, changed.id, changed.owner, changed.value) == ("changed", "sensor/1", meshd.node_id, None)
    assert changed.record.type_name == ""
    assert synced == meshd_client.Event("synced")


def awaited(events, kind, publish):
    """The first event of `kind`, with `publish` called every 0.2 s until it comes.

    A node publishes only to the nodes it knows subscribe and sends nothing again,
    so what it publishes before the subscription reaches it is lost."""
    publish()
    arrived = threading.Event()

    def again():
        while not arrived.wait(0.2):
            publish()

    publisher = threading.Thread(target=again)
    give_up = threading.Timer(WITHIN_S, events.close)
    publisher.start()
    give_up.start()
    try:
        for event in events:
            if event.kind == kind:
                return event
    finally:
        arrived.set()
        give_up.cancel()
        publisher.join(WITHIN_S)
    pytest.fail(f"no {kind} event within {WITHIN_S} s")


@pytest.fixture
def pair(daemons):
    """Two meshd, A and B, that dial each other."""
    a, b = daemons("a"), daemons("b")
    a.start(dial=[b])
    b.start(dial=[a])
    return a, b


def test_a_value_published_at_one_node_is_changed_at_a_node_that_subscribes(pair):
    a, b = pair
    with connect(a.socket) as publisher, connect(b.socket) as reader:
        with reader.subscribe("sensor/**", DoubleValue) as events:
            event = awaited(
                events, "changed", lambda: publisher.publish("sensor/warehouse-1", DoubleValue(value=23.4), ttl=15))
    assert (event.id, event.owner, event.value.value) == ("sensor/warehouse-1", a.node_id, 23.4)
    assert event.version == event.record.version and event.record.live
    assert event.count is None


def test_a_value_its_owner_stops_publishing_expires_at_a_node_that_subscribes(pair):
    a, b = pair
    with connect(a.socket) as publisher, connect(b.socket) as reader:
        with reader.subscribe("sensor/**", DoubleValue) as events:
            awaited(events, "changed", lambda: publisher.publish("sensor/brief", DoubleValue(value=1.0), ttl=0.5))
            expired = awaited(events, "expired", lambda: None)
    assert expired == meshd_client.Event("expired", id="sensor/brief", owner=a.node_id)


def test_a_deletion_published_at_one_node_is_deleted_at_a_node_that_subscribes(pair):
    a, b = pair
    with connect(a.socket) as publisher, connect(b.socket) as reader:
        with reader.subscribe("sensor/**", DoubleValue) as events:
            changed = awaited(events, "changed", lambda: publisher.publish("sensor/gone", DoubleValue(value=2.0), ttl=15))
            deleted = awaited(events, "deleted", lambda: publisher.PublishEntity(pb.PublishEntityRequest(
                id="sensor/gone", type=READING, lifetime_ms=15_000, delete=True)))
    assert (deleted.id, deleted.owner, deleted.value) == ("sensor/gone", a.node_id, None)
    assert deleted.version > changed.version and not deleted.record.live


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
                    asked = Int32Value.FromString(event.offered.spec).value
                    self.requests.put(pb.ServeRequest(update=pb.Update(
                        request_id=next(self.request_ids), task_id=event.offered.id,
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


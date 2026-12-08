"""meshd_client.aio against real meshd processes.

Bodies are protobuf's wrapper messages: a note is a StringValue, and the task
CountTo is an Int32Value whose result is the next number.
"""

import asyncio
import contextlib

import grpc
import pytest
from google.protobuf import descriptor_pb2, descriptor_pool, message_factory
from google.protobuf.wrappers_pb2 import BoolValue, Int32Value, StringValue

from meshd_client import pb
from meshd_client.aio import (
    AlreadyExists, Changed, Deleted, InvalidArgument, MeshError, OutOfRange, ResourceExhausted,
    Synced, TaskCancelled, TaskFailed, Unavailable, connect)

WITHIN_S = 20
GRPC_LIMIT = 4 * 1024 * 1024
"""gRPC's default limit of a message received, in bytes."""


def run(test):
    """Runs a test's coroutine, failing it if it has not ended in time."""
    return asyncio.run(asyncio.wait_for(test, 2 * WITHIN_S))


@pytest.fixture
def two(daemons):
    """Node a, which serves, and node b, linked to it, which runs tasks."""
    a, b = daemons("a"), daemons("b")
    a.start()
    b.start(dial=[a])
    return a, b


async def until(events, wanted):
    async for event in events:
        if wanted(event):
            return event
    raise AssertionError("the events ended")


@contextlib.asynccontextmanager
async def counter(mesh, entity_id, count_to):
    """Serves a note that runs Int32Value tasks with `count_to`, publishing it
    again and again: a node holds the record only from a publish made after it
    subscribed."""
    async with mesh.serve(entity_id, StringValue, {Int32Value: count_to}) as serving:
        async def republish():
            while True:
                await serving.publish(StringValue(value="counter"), ttl=60)
                await asyncio.sleep(0.2)

        again = asyncio.ensure_future(republish())
        try:
            yield serving
        finally:
            again.cancel()
            with contextlib.suppress(asyncio.CancelledError):
                await again


def test_node_is_the_node_that_meshd_serves(meshd):
    async def test():
        async with connect(meshd.socket) as mesh:
            return (await mesh.node()).id

    assert run(test()) == meshd.node_id


def test_a_published_entity_is_listed_and_subscribed_to_decoded(meshd):
    async def test():
        async with connect(meshd.socket) as mesh:
            published = await mesh.publish("note/1", StringValue(value="hello"), ttl=60)
            assert (published.id, published.owner, published.live) == ("note/1", meshd.node_id, True)
            assert (published.type, published.value, published.ttl) == (
                StringValue, StringValue(value="hello"), 60.0)

            listed = await mesh.entities("note/**", StringValue)
            assert [(r.id, r.value) for r in listed] == [("note/1", StringValue(value="hello"))]

            async with mesh.subscribe("note/**", StringValue) as events:
                first = await events.__anext__()
                second = await events.__anext__()
        assert isinstance(first, Changed) and first.record.value == StringValue(value="hello")
        assert second == Synced()

    run(test())


def test_a_deletion_is_a_deleted_event(meshd):
    async def test():
        async with connect(meshd.socket) as mesh:
            await mesh.publish("note/1", StringValue(value="hello"), ttl=60)
            async with mesh.subscribe("note/**", StringValue) as events:
                await until(events, lambda e: isinstance(e, Synced))
                deleted = await mesh.delete("note/1", StringValue, ttl=60)
                event = await until(events, lambda e: not isinstance(e, Changed))
        assert not deleted.live
        assert isinstance(event, Deleted)
        assert (event.record.id, event.record.live, event.record.type) == ("note/1", False, StringValue)

    run(test())


def test_a_type_the_call_was_not_given_leaves_the_value_none(meshd):
    async def test():
        async with connect(meshd.socket) as mesh:
            await mesh.publish("note/1", StringValue(value="hello"), ttl=60)
            unknown, = await mesh.entities("note/**", BoolValue)
            known, = await mesh.entities("note/**", StringValue)
        assert (unknown.type, unknown.value) == (None, None)
        assert StringValue.FromString(unknown.raw.body).value == "hello"
        assert known.value == StringValue(value="hello")

    run(test())


def test_a_body_that_does_not_decode_is_left_undecoded_and_logged(meshd, caplog):
    async def test():
        async with connect(meshd.socket) as mesh:
            await mesh.stub.PublishEntity(pb.PublishEntityRequest(
                id="note/bad", type="google.protobuf.StringValue", lifetime_ms=60_000,
                body=b"\xff\xff\xff"))
            listed = await mesh.entities("note/**", StringValue)
            async with mesh.subscribe("note/**", StringValue) as events:
                changed = await until(events, lambda e: isinstance(e, Changed))
            return listed, changed.record

    listed, subscribed = run(test())
    for record in (*listed, subscribed):
        assert (record.id, record.type, record.value, record.raw.body) == (
            "note/bad", None, None, b"\xff\xff\xff")
    warned = [r for r in caplog.records if r.name == "meshd_client" and r.levelname == "WARNING"]
    assert len(warned) == 2 and all("note/bad" in r.getMessage() for r in warned)


def test_a_read_that_times_out_leaves_the_subscription_reading(meshd):
    async def test():
        async with connect(meshd.socket) as mesh:
            async with mesh.subscribe("note/**", StringValue) as events:
                assert await events.__anext__() == Synced()
                with pytest.raises(asyncio.TimeoutError):
                    await asyncio.wait_for(events.__anext__(), 0.3)
                await mesh.publish("note/1", StringValue(value="hello"), ttl=60)
                return await asyncio.wait_for(events.__anext__(), WITHIN_S)

    event = run(test())
    assert isinstance(event, Changed) and event.record.value == StringValue(value="hello")


def test_two_readers_of_one_subscription_each_get_a_different_event(meshd):
    async def test():
        async with connect(meshd.socket) as mesh:
            async with mesh.subscribe("note/**", StringValue) as events:
                assert await events.__anext__() == Synced()
                readers = [asyncio.ensure_future(events.__anext__()) for _ in range(2)]
                await asyncio.sleep(0.2)
                await mesh.publish("note/1", StringValue(value="one"), ttl=60)
                await asyncio.wait(readers, timeout=WITHIN_S, return_when=asyncio.FIRST_COMPLETED)
                await asyncio.sleep(0.5)
                first = [reader.result().record.value.value for reader in readers if reader.done()]
                await mesh.publish("note/2", StringValue(value="two"), ttl=60)
                await asyncio.wait(readers, timeout=WITHIN_S)
                return first, sorted(reader.result().record.value.value for reader in readers)

    first, both = run(test())
    assert (first, both) == (["one"], ["one", "two"])


def test_cancelling_the_reader_of_a_closed_subscription_cancels_it(meshd):
    async def test():
        async with connect(meshd.socket) as mesh:
            events = mesh.subscribe("note/**", StringValue)
            synced = asyncio.Event()

            async def read():
                async for event in events:
                    if isinstance(event, Synced):
                        synced.set()
                return "read on"

            reader = asyncio.ensure_future(read())
            await synced.wait()
            events.close()
            reader.cancel()
            return await asyncio.gather(reader, return_exceptions=True)

    outcome, = run(test())
    assert isinstance(outcome, asyncio.CancelledError)


def test_leaving_a_subscription_ends_its_iteration_without_an_error(meshd):
    async def test():
        async with connect(meshd.socket) as mesh:
            await mesh.publish("note/1", StringValue(value="hello"), ttl=60)
            synced = asyncio.Event()

            async def read(events):
                seen = []
                async for event in events:
                    seen.append(event)
                    if isinstance(event, Synced):
                        synced.set()
                return seen

            async with mesh.subscribe("note/**", StringValue) as events:
                reader = asyncio.ensure_future(read(events))
                await synced.wait()
            return await reader

    seen = run(test())
    assert [type(event) for event in seen] == [Changed, Synced]


def test_a_task_runs_on_a_served_entity_of_another_node_and_is_watched_by_its_id(two):
    a, b = two

    async def test():
        seen = asyncio.Event()

        async def count_to(task, spec):
            await task.progress(Int32Value(value=spec.value))
            await seen.wait()
            return Int32Value(value=spec.value + 1)

        async with connect(a.socket) as server, connect(b.socket) as client:
            async with counter(server, "counter/1", count_to):
                task_run = await client.run_task(
                    "counter/1", Int32Value(value=41), entity=StringValue, ttl=30, wait=WITHIN_S,
                    feedback=Int32Value, result=Int32Value)
                async for status in task_run:
                    if status.state == pb.TASK_STATE_RUNNING and status.detail == Int32Value(value=41):
                        seen.set()
                        break
                result = await task_run.result()
                watched = await client.watch_task(task_run.id, spec=Int32Value, result=Int32Value)
                assert (watched.latest.spec, await watched.result()) == (Int32Value(value=41), result)
                return task_run, result

    task_run, result = run(test())
    assert result == Int32Value(value=42)
    done = task_run.latest
    assert (done.state, done.outcome, done.spec) == (pb.TASK_STATE_DONE, pb.OUTCOME_OK, Int32Value(value=41))
    assert (done.owner, done.author, done.assignee) == (a.node_id, b.node_id, "counter/1")


def test_a_handler_that_raises_fails_its_task_and_is_logged(two, caplog):
    a, b = two

    async def count_to(task, spec):
        raise RuntimeError("cannot count")

    async def test():
        async with connect(a.socket) as server, connect(b.socket) as client:
            async with counter(server, "counter/1", count_to):
                task_run = await client.run_task(
                    "counter/1", Int32Value(value=41), entity=StringValue, ttl=30, wait=WITHIN_S)
                with pytest.raises(TaskFailed) as failed:
                    await task_run.result()
                return failed.value

    failed = run(test())
    assert failed.cause == pb.CAUSE_AGENT
    assert failed.task.outcome == pb.OUTCOME_FAILED
    logged = [r for r in caplog.records if r.name == "meshd_client" and r.exc_info]
    assert [str(r.exc_info[1]) for r in logged] == ["cannot count"]


def test_a_handler_whose_await_someone_else_cancels_fails_its_task_and_is_logged(two, caplog):
    a, b = two

    async def count_to(task, spec):
        inner = asyncio.ensure_future(asyncio.sleep(3600))
        asyncio.get_running_loop().call_later(0.1, inner.cancel)
        await inner

    async def test():
        async with connect(a.socket) as server, connect(b.socket) as client:
            async with counter(server, "counter/1", count_to):
                task_run = await client.run_task(
                    "counter/1", Int32Value(value=41), entity=StringValue, ttl=30, wait=WITHIN_S)
                with pytest.raises(TaskFailed) as failed:
                    await asyncio.wait_for(task_run.result(), 5)
                return failed.value

    failed = run(test())
    assert failed.cause == pb.CAUSE_AGENT
    logged = [r for r in caplog.records if r.name == "meshd_client" and r.exc_info]
    assert [type(r.exc_info[1]) for r in logged] == [asyncio.CancelledError]


def test_a_run_closed_while_its_task_runs_ends_its_iteration_and_its_call(two):
    a, b = two

    async def count_to(task, spec):
        await asyncio.sleep(3600)

    async def test():
        async with connect(a.socket) as server, connect(b.socket) as client:
            async with counter(server, "counter/1", count_to):
                async with await client.run_task(
                        "counter/1", Int32Value(value=41), entity=StringValue, ttl=30,
                        wait=WITHIN_S) as task_run:
                    await until(task_run, lambda status: status.state == pb.TASK_STATE_RUNNING)

                async def rest():
                    return [status async for status in task_run]

                after = await asyncio.wait_for(rest(), WITHIN_S)
                with pytest.raises(Unavailable):
                    await asyncio.wait_for(task_run.result(), WITHIN_S)
                return after, task_run._stream._call.done()

    assert run(test()) == ([], True)


def test_a_task_cancelled_by_its_author_ends_cancelled(two):
    a, b = two

    async def count_to(task, spec):
        await task.wait_for_cancel()
        assert task.cancel_requested
        raise TaskCancelled()

    async def test():
        async with connect(a.socket) as server, connect(b.socket) as client:
            async with counter(server, "counter/1", count_to):
                task_run = await client.run_task(
                    "counter/1", Int32Value(value=41), entity=StringValue, ttl=30, wait=WITHIN_S)
                await until(task_run, lambda status: status.state == pb.TASK_STATE_RUNNING)
                asked = await task_run.cancel()
                with pytest.raises(TaskCancelled) as cancelled:
                    await task_run.result()
                return asked, cancelled.value

    asked, cancelled = run(test())
    assert asked.cancel_requested
    assert (cancelled.task.state, cancelled.task.outcome) == (pb.TASK_STATE_DONE, pb.OUTCOME_CANCELLED)


def test_a_wait_for_the_result_that_times_out_leaves_the_task_running(two):
    a, b = two

    async def test():
        go = asyncio.Event()

        async def count_to(task, spec):
            await go.wait()
            return Int32Value(value=spec.value + 1)

        async with connect(a.socket) as server, connect(b.socket) as client:
            async with counter(server, "counter/1", count_to):
                task_run = await client.run_task(
                    "counter/1", Int32Value(value=41), entity=StringValue, ttl=30, wait=WITHIN_S,
                    result=Int32Value)
                with pytest.raises(asyncio.TimeoutError):
                    await asyncio.wait_for(task_run.result(), 0.5)
                go.set()
                return await asyncio.wait_for(task_run.result(), WITHIN_S)

    assert run(test()) == Int32Value(value=42)


def test_a_result_that_does_not_decode_is_left_as_bytes_and_logged(two, caplog):
    a, b = two

    class Undecodable:
        def SerializeToString(self):
            return b"\xff\xff\xff"

    async def count_to(task, spec):
        return Undecodable()

    async def test():
        async with connect(a.socket) as server, connect(b.socket) as client:
            async with counter(server, "counter/1", count_to):
                task_run = await client.run_task(
                    "counter/1", Int32Value(value=41), entity=StringValue, ttl=30, wait=WITHIN_S,
                    result=Int32Value)
                return await task_run.result(), task_run.latest

    result, done = run(test())
    assert (result, done.outcome, done.detail) == (b"\xff\xff\xff", pb.OUTCOME_OK, b"\xff\xff\xff")
    warned = [r for r in caplog.records if r.name == "meshd_client" and r.levelname == "WARNING"]
    assert [done.id.hex() in r.getMessage() for r in warned] == [True]


def test_a_result_meshd_refuses_fails_the_task_and_is_logged(two, caplog):
    a, b = two

    async def count_to(task, spec):
        return StringValue(value="x" * 70_000)

    async def test():
        async with connect(a.socket) as server, connect(b.socket) as client:
            async with counter(server, "counter/1", count_to):
                task_run = await client.run_task(
                    "counter/1", Int32Value(value=41), entity=StringValue, ttl=30, wait=WITHIN_S)
                with pytest.raises(TaskFailed) as failed:
                    await asyncio.wait_for(task_run.result(), WITHIN_S)
                return failed.value

    failed = run(test())
    assert failed.cause == pb.CAUSE_AGENT
    warned = [r.getMessage() for r in caplog.records if r.name == "meshd_client"]
    assert len(warned) == 1 and "INVALID_ARGUMENT" in warned[0], warned


def test_feedback_of_several_classes_is_refused_before_any_call(tmp_path):
    async def test():
        async with connect(tmp_path / "absent.sock") as mesh:
            with pytest.raises(TypeError):
                await mesh.run_task("counter/1", Int32Value(value=1), ttl=1,
                                    feedback=(Int32Value, StringValue))
            with pytest.raises(TypeError):
                await mesh.watch_task(b"\x01" * 16, feedback=(Int32Value, StringValue))

    run(test())


def test_an_enum_is_refused_as_a_type_before_any_call(tmp_path):
    async def test():
        async with connect(tmp_path / "absent.sock") as mesh:
            with pytest.raises(TypeError):
                await mesh.entities("note/**", pb.TaskState)
            with pytest.raises(TypeError):
                await mesh.run_task("counter/1", Int32Value(value=1), ttl=1, feedback=pb.TaskState)

    run(test())


def test_serving_an_entity_the_node_serves_already_is_already_exists(meshd):
    async def nothing(task, spec):
        return None

    async def test():
        async with connect(meshd.socket) as mesh:
            async with mesh.serve("counter/1", StringValue, {Int32Value: nothing}):
                with pytest.raises(AlreadyExists) as refused:
                    async with mesh.serve("counter/1", StringValue, {Int32Value: nothing}):
                        pass
        return refused.value

    refused = run(test())
    assert refused.code == grpc.StatusCode.ALREADY_EXISTS


def task_classes(n):
    """n distinct message classes, as an application with n task types has."""
    file = descriptor_pb2.FileDescriptorProto(name="many_tasks.proto", package="many")
    for i in range(n):
        file.message_type.add(name=f"Task{i}")
    pool = descriptor_pool.DescriptorPool()
    pool.Add(file)
    return [message_factory.GetMessageClass(pool.FindMessageTypeByName(f"many.Task{i}"))
            for i in range(n)]


def test_serving_256_task_types_is_invalid_argument_naming_255(meshd):
    async def nothing(task, spec):
        return None

    async def test():
        async with connect(meshd.socket) as mesh:
            with pytest.raises(InvalidArgument) as refused:
                async with mesh.serve("counter/1", StringValue,
                                      {c: nothing for c in task_classes(256)}):
                    pass
        return refused.value

    refused = run(test())
    assert "255" in refused.message, refused.message


def test_a_refused_publish_raises_and_the_stream_goes_on(meshd):
    async def nothing(task, spec):
        return None

    async def test():
        async with connect(meshd.socket) as mesh:
            async with mesh.serve("counter/1", StringValue, {Int32Value: nothing}) as serving:
                with pytest.raises(InvalidArgument) as refused:
                    await serving.publish(StringValue(value="x" * 70_000), ttl=60)
                return refused.value, await serving.publish(StringValue(value="small"), ttl=60)

    refused, published = run(test())
    assert "65393 bytes" in refused.message, refused.message
    assert (published.value, published.accepts) == (StringValue(value="small"), (Int32Value,))


def test_a_serve_publish_over_grpc_s_limit_is_out_of_range_and_ends_the_block(meshd):
    async def nothing(task, spec):
        return None

    async def test():
        async with connect(meshd.socket) as mesh:
            with pytest.raises(OutOfRange) as left:
                async with mesh.serve("counter/1", StringValue, {Int32Value: nothing}) as serving:
                    with pytest.raises(OutOfRange) as refused:
                        await serving.publish(StringValue(value="x" * (GRPC_LIMIT + 1)), ttl=60)
        return refused.value, left.value

    refused, left = run(test())
    assert refused.code == grpc.StatusCode.OUT_OF_RANGE
    assert str(GRPC_LIMIT) in refused.message, refused.message
    assert (left.code, left.message) == (refused.code, refused.message)


def test_a_publish_over_grpc_s_limit_is_out_of_range_and_the_mesh_goes_on(meshd):
    async def test():
        async with connect(meshd.socket) as mesh:
            with pytest.raises(OutOfRange) as refused:
                await mesh.publish("note/1", StringValue(value="x" * (GRPC_LIMIT + 1)), ttl=60)
            published = await mesh.publish("note/1", StringValue(value="small"), ttl=60)
        return refused.value, published

    refused, published = run(test())
    assert str(GRPC_LIMIT) in refused.message, refused.message
    assert published.value == StringValue(value="small")


def test_a_list_over_grpc_s_limit_is_resource_exhausted_at_the_client(meshd):
    """Each record fits one message of the mesh; together they do not fit one of gRPC."""
    body = "x" * 60_000
    count = GRPC_LIMIT // len(body) + 2

    async def test():
        async with connect(meshd.socket) as mesh:
            await asyncio.gather(*(
                mesh.publish(f"note/{i}", StringValue(value=body), ttl=60) for i in range(count)))
            with pytest.raises(ResourceExhausted) as refused:
                await mesh.entities("note/**", StringValue)
            listed = await mesh.entities("note/1", StringValue)
        return refused.value, listed

    refused, listed = run(test())
    assert refused.code == grpc.StatusCode.RESOURCE_EXHAUSTED
    assert [r.id for r in listed] == ["note/1"]


def test_no_meshd_on_the_socket_is_unavailable(tmp_path):
    async def test():
        async with connect(tmp_path / "absent.sock") as mesh:
            with pytest.raises(Unavailable) as failed:
                await mesh.node()
        return failed.value

    failed = run(test())
    assert isinstance(failed, MeshError) and failed.code == grpc.StatusCode.UNAVAILABLE


@pytest.mark.parametrize("ttl", [0, -1, float("inf"), float("nan")])
def test_a_duration_that_is_not_positive_and_finite_is_refused_before_any_call(tmp_path, ttl):
    async def test():
        async with connect(tmp_path / "absent.sock") as mesh:
            with pytest.raises(ValueError):
                await mesh.publish("note/1", StringValue(value="hello"), ttl=ttl)
            with pytest.raises(ValueError):
                await mesh.run_task("note/1", Int32Value(value=1), ttl=1, wait=ttl)

    run(test())

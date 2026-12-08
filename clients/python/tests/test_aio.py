"""meshd_client.aio against real meshd processes.

Bodies are protobuf's wrapper messages: a note is a StringValue, and the task
CountTo is an Int32Value whose result is the next number.
"""

import asyncio
import contextlib

import grpc
import pytest
from google.protobuf.wrappers_pb2 import BoolValue, Int32Value, StringValue

from meshd_client import pb
from meshd_client.aio import (
    AlreadyExists, Changed, Deleted, InvalidArgument, MeshError, Synced, TaskCancelled,
    TaskFailed, Unavailable, connect)

WITHIN_S = 20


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


def test_a_refused_publish_raises_and_the_stream_goes_on(meshd):
    async def nothing(task, spec):
        return None

    async def test():
        async with connect(meshd.socket) as mesh:
            async with mesh.serve("counter/1", StringValue, {Int32Value: nothing}) as serving:
                with pytest.raises(InvalidArgument):
                    await serving.publish(StringValue(value="x" * 70_000), ttl=60)
                return await serving.publish(StringValue(value="small"), ttl=60)

    published = run(test())
    assert (published.value, published.accepts) == (StringValue(value="small"), (Int32Value,))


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

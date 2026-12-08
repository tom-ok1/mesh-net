"""An asyncio client of meshd whose types are the application's protobuf classes.

    from meshd_client.aio import connect, Changed

    async with connect("/run/meshd/meshd.sock") as mesh:
        async with mesh.subscribe("drone/**", Drone) as events:
            async for event in events:
                if isinstance(event, Changed):
                    print(event.record.id, event.record.value)

Durations are seconds. Every error of meshd is a `MeshError`; a task that did
not end OK is a `TaskError`.
"""

from __future__ import annotations

import asyncio
import itertools
import logging
import math
from dataclasses import dataclass
from typing import Any, Awaitable, Callable, Mapping, Optional, Union

import grpc
from google.protobuf.message import DecodeError, Message

from meshd_client import MeshStub, channel, pb

__all__ = [
    "AlreadyExists", "Changed", "DeadlineExceeded", "Deleted", "Event", "Expired",
    "FailedPrecondition", "InvalidArgument", "Mesh", "MeshError", "NotFound",
    "OfferedTask", "OutOfRange", "Record", "ResourceExhausted", "Serving", "Skipped",
    "Subscription", "Synced", "TaskCancelled", "TaskError", "TaskFailed", "TaskRun",
    "TaskStatus", "Unavailable", "connect",
]

logger = logging.getLogger("meshd_client")


class MeshError(Exception):
    """meshd refused a call, or the call could not reach it."""

    def __init__(self, code: grpc.StatusCode, message: str):
        super().__init__(f"{code.name}: {message}")
        self.code = code
        self.message = message


class InvalidArgument(MeshError):
    pass


class OutOfRange(MeshError):
    pass


class NotFound(MeshError):
    pass


class FailedPrecondition(MeshError):
    pass


class AlreadyExists(MeshError):
    pass


class ResourceExhausted(MeshError):
    pass


class DeadlineExceeded(MeshError):
    pass


class Unavailable(MeshError):
    pass


_ERRORS = {
    grpc.StatusCode.INVALID_ARGUMENT: InvalidArgument,
    grpc.StatusCode.OUT_OF_RANGE: OutOfRange,
    grpc.StatusCode.NOT_FOUND: NotFound,
    grpc.StatusCode.FAILED_PRECONDITION: FailedPrecondition,
    grpc.StatusCode.ALREADY_EXISTS: AlreadyExists,
    grpc.StatusCode.RESOURCE_EXHAUSTED: ResourceExhausted,
    grpc.StatusCode.DEADLINE_EXCEEDED: DeadlineExceeded,
    grpc.StatusCode.UNAVAILABLE: Unavailable,
}
_CODES = {code.value[0]: code for code in grpc.StatusCode}


def _error(code: Union[grpc.StatusCode, int], message: str) -> MeshError:
    if not isinstance(code, grpc.StatusCode):
        code = _CODES.get(code, grpc.StatusCode.UNKNOWN)
    return _ERRORS.get(code, MeshError)(code, message)


class TaskError(Exception):
    """A task that did not end OK. `task` is its last `TaskStatus`; a handler that
    raises `TaskCancelled()` may leave it None."""

    def __init__(self, task: Optional[TaskStatus] = None):
        super().__init__(task)
        self.task = task


class TaskFailed(TaskError):
    @property
    def cause(self) -> int:
        """Why, a `pb.Cause` value."""
        return self.task.cause


class TaskCancelled(TaskError):
    pass


def _ms(seconds: float) -> int:
    if not (math.isfinite(seconds) and seconds > 0):
        raise ValueError(f"a duration is a positive, finite number of seconds, not {seconds!r}")
    return max(1, round(seconds * 1000))


def _name(message_type) -> str:
    if not (isinstance(message_type, type) and issubclass(message_type, Message)):
        raise TypeError(f"{message_type!r} is not a protobuf message class")
    return message_type.DESCRIPTOR.full_name


def _known(*types) -> dict:
    return {_name(t): t for t in types}


async def _unary(call):
    try:
        return await call
    except grpc.aio.AioRpcError as failed:
        raise _error(failed.code(), failed.details() or "") from None


def _decode(cls, body: bytes, otherwise, about: str):
    """`body` as a `cls`, else `otherwise`, with a warning."""
    try:
        return cls.FromString(body)
    except DecodeError:
        logger.warning("%s: its body is no %s, left undecoded", about, _name(cls))
        return otherwise


class _Stream:
    """A server stream read by one caller at a time, whose reads outlive a
    caller's cancelled wait."""

    def __init__(self, call):
        self._call = call
        self._lock = asyncio.Lock()
        self._reading: Optional[asyncio.Future] = None
        self._closed = False

    def close(self) -> None:
        self._closed = True
        self._call.cancel()

    async def next(self):
        """The next message, or None at the stream's end or once closed."""
        async with self._lock:
            if self._closed:
                return None
            if self._reading is None:
                self._reading = asyncio.ensure_future(self._read())
            message = await asyncio.shield(self._reading)
            self._reading = None
        if isinstance(message, MeshError):
            if self._closed:
                return None
            raise message
        return None if message is grpc.aio.EOF else message

    async def _read(self):
        try:
            return await self._call.read()
        except grpc.aio.AioRpcError as failed:
            return _error(failed.code(), failed.details() or "")
        except asyncio.CancelledError:
            return _error(grpc.StatusCode.CANCELLED, "the call was cancelled")


@dataclass(frozen=True)
class Record:
    """An entity as this node holds it. `type` and `value` are None when its type
    is not one of the classes the call was given, or its body does not decode as
    it; `raw` still holds it."""

    id: str
    owner: int
    version: int
    ttl: float
    live: bool
    type: Any
    value: Any
    accepts: tuple
    raw: pb.EntityRecord


def _record(raw: pb.EntityRecord, known: dict) -> Record:
    cls = known.get(raw.type_name)
    value = None if cls is None else _decode(cls, raw.body, None, f"entity {raw.id}")
    return Record(
        id=raw.id, owner=raw.owner, version=raw.version, ttl=raw.lifetime_ms / 1000,
        live=raw.live, type=None if value is None else cls, value=value,
        accepts=tuple(known.get(t.type_name, t) for t in raw.accepts), raw=raw)


@dataclass(frozen=True)
class Changed:
    record: Record


@dataclass(frozen=True)
class Deleted:
    record: Record


@dataclass(frozen=True)
class Expired:
    id: str
    owner: int


@dataclass(frozen=True)
class Synced:
    pass


@dataclass(frozen=True)
class Skipped:
    count: int


Event = Union[Changed, Deleted, Expired, Synced, Skipped]


def _event(raw: pb.EntityEvent, known: dict) -> Optional[Event]:
    """The event, or None for one this client does not know."""
    kind = raw.WhichOneof("event")
    if kind == "changed":
        record = _record(raw.changed, known)
        return Changed(record) if record.live else Deleted(record)
    if kind == "expired":
        return Expired(raw.expired.id, raw.expired.owner)
    if kind == "synced":
        return Synced()
    if kind == "skipped":
        return Skipped(raw.skipped.count)
    return None


class Subscription:
    """The events of a subscription. Leaving its block, or `close()`, ends it."""

    def __init__(self, call, known: dict):
        self._stream = _Stream(call)
        self._known = known

    def close(self) -> None:
        self._stream.close()

    async def __aenter__(self) -> Subscription:
        return self

    async def __aexit__(self, *_) -> None:
        self.close()

    def __aiter__(self) -> Subscription:
        return self

    async def __anext__(self) -> Event:
        while True:
            raw = await self._stream.next()
            if raw is None:
                raise StopAsyncIteration
            event = _event(raw, self._known)
            if event is not None:
                return event


@dataclass(frozen=True)
class TaskStatus:
    """A task as this node holds it. `spec` and `detail` are decoded when the call
    was given their class and they decode as it, else bytes."""

    id: bytes
    state: int
    outcome: int
    cause: int
    author: int
    owner: int
    assignee: str
    cancel_requested: bool
    lost: bool
    spec: Any
    detail: Any
    raw: pb.Task


class _TaskTypes:
    def __init__(self, spec, feedback, result):
        self.spec = spec
        self.feedback = feedback
        self.result = result
        self.names = list(_known(*filter(None, (spec, feedback, result))))

    def status(self, raw: pb.Task) -> TaskStatus:
        about = f"task {raw.id.hex()}"
        spec = raw.spec
        if self.spec is not None and raw.type_name == _name(self.spec):
            spec = _decode(self.spec, raw.spec, raw.spec, about)
        detail = raw.detail
        if raw.state == pb.TASK_STATE_RUNNING and self.feedback is not None:
            detail = _decode(self.feedback, raw.detail, raw.detail, about)
        elif raw.outcome == pb.OUTCOME_OK and self.result is not None:
            detail = _decode(self.result, raw.detail, raw.detail, about)
        return TaskStatus(
            id=raw.id, state=raw.state, outcome=raw.outcome, cause=raw.cause, author=raw.author,
            owner=raw.owner, assignee=raw.assignee, cancel_requested=raw.cancel_requested,
            lost=raw.lost, spec=spec, detail=detail, raw=raw)


class TaskRun:
    """A task followed to its end: each of its states, from the first one.
    Leaving its block, or `close()`, ends it."""

    def __init__(self, stub: MeshStub, stream: _Stream, types: _TaskTypes, first: pb.Task):
        self._stub = stub
        self._stream = stream
        self._types = types
        self.latest = types.status(first)
        self.id = first.id
        self._first: Optional[TaskStatus] = self.latest

    def close(self) -> None:
        self._first = None
        self._stream.close()

    async def __aenter__(self) -> TaskRun:
        return self

    async def __aexit__(self, *_) -> None:
        self.close()

    def __aiter__(self) -> TaskRun:
        return self

    async def __anext__(self) -> TaskStatus:
        if self._first is not None:
            first, self._first = self._first, None
            return first
        raw = await self._stream.next()
        if raw is None:
            raise StopAsyncIteration
        self.latest = self._types.status(raw)
        return self.latest

    async def result(self):
        """The result once DONE; TaskFailed or TaskCancelled if it did not end OK."""
        async for _ in self:
            pass
        task = self.latest
        if task.state != pb.TASK_STATE_DONE:
            raise _error(grpc.StatusCode.UNAVAILABLE, "the task's stream ended before the task")
        if task.outcome == pb.OUTCOME_OK:
            return task.detail
        if task.outcome == pb.OUTCOME_CANCELLED:
            raise TaskCancelled(task)
        raise TaskFailed(task)

    async def cancel(self) -> TaskStatus:
        """Asks the node that runs the task to stop it; the run's end says what came of it."""
        request = pb.CancelTaskRequest(task_id=self.id, known_types=self._types.names)
        return self._types.status(await _unary(self._stub.CancelTask(request)))


async def _task_run(stub: MeshStub, call, types: _TaskTypes) -> TaskRun:
    stream = _Stream(call)
    try:
        first = await stream.next()
    except BaseException:
        stream.close()
        raise
    if first is None:
        raise _error(grpc.StatusCode.UNAVAILABLE, "the task's stream ended before the task")
    return TaskRun(stub, stream, types, first)


class OfferedTask:
    """A task a `Serving` runs: what its handler is given."""

    def __init__(self, serving: Serving, raw: pb.Task, spec, cancel: asyncio.Event):
        self.id = raw.id
        self.author = raw.author
        self.spec = spec
        self.raw = raw
        self._serving = serving
        self._cancel = cancel

    @property
    def cancel_requested(self) -> bool:
        """Its author asked to stop it: raising TaskCancelled ends it cancelled."""
        return self._cancel.is_set()

    async def wait_for_cancel(self) -> None:
        """Returns once its author asked to stop it."""
        await self._cancel.wait()

    async def progress(self, message) -> None:
        """Sends a feedback, which its author reads as the RUNNING task's detail."""
        await self._serving._update(self.id, pb.TASK_STATE_RUNNING, detail=message.SerializeToString())


Handler = Callable[[OfferedTask, Any], Awaitable[Any]]


class Serving:
    """An entity this client serves: see `Mesh.serve`."""

    def __init__(self, stub: MeshStub, entity_id: str, entity_type, handlers: Mapping[Any, Handler]):
        self._stub = stub
        self._open = pb.Open(
            entity_id=entity_id, entity_type=_name(entity_type), task_types=[_name(t) for t in handlers])
        self._handlers = {_name(t): (t, handler) for t, handler in handlers.items()}
        self._known = _known(entity_type, *handlers)
        self._requests: asyncio.Queue = asyncio.Queue()
        self._ids = itertools.count(1)
        self._pending: dict = {}
        self._cancels: dict = {}
        self._tasks: set = set()
        self._closing = False
        self._ended: Optional[MeshError] = None
        self._failed: Optional[MeshError] = None

    async def __aenter__(self) -> Serving:
        self._requests.put_nowait(pb.ServeRequest(open=self._open))
        self._stream = _Stream(self._stub.Serve(self._sent()))
        try:
            first = await self._stream.next()
        except BaseException:
            self._stream.close()
            raise
        if first is None or first.WhichOneof("event") != "opened":
            self._stream.close()
            raise _error(grpc.StatusCode.INTERNAL, f"the Serve stream began with {first}")
        self._reader = asyncio.ensure_future(self._read())
        return self

    async def __aexit__(self, failed, *_) -> None:
        self._closing = True
        for task in self._tasks:
            task.cancel()
        self._stream.close()
        await asyncio.gather(self._reader, *self._tasks, return_exceptions=True)
        if failed is None and self._failed is not None:
            raise self._failed

    async def publish(self, message, *, ttl: float) -> Record:
        """Publishes the entity with `message` as its body, accepting the handlers' types."""
        lifetime_ms = _ms(ttl)
        published = await self._ask(lambda request_id: pb.ServeRequest(publish=pb.Publish(
            request_id=request_id, lifetime_ms=lifetime_ms, body=message.SerializeToString())))
        return _record(published.record, self._known)

    async def _update(self, task_id: bytes, state: int, *, outcome=pb.OUTCOME_UNSPECIFIED,
                      cause=pb.CAUSE_UNSPECIFIED, detail=b"") -> pb.Updated:
        return await self._ask(lambda request_id: pb.ServeRequest(update=pb.Update(
            request_id=request_id, task_id=task_id, state=state, outcome=outcome, cause=cause,
            detail=detail)))

    async def _ask(self, request: Callable[[int], pb.ServeRequest]):
        if self._ended is not None:
            raise self._ended
        request_id = next(self._ids)
        answer = asyncio.get_running_loop().create_future()
        self._pending[request_id] = answer
        try:
            self._requests.put_nowait(request(request_id))
            return await answer
        finally:
            self._pending.pop(request_id, None)

    async def _sent(self):
        while True:
            yield await self._requests.get()

    async def _read(self) -> None:
        ended = _error(grpc.StatusCode.UNAVAILABLE, "meshd ended the Serve stream")
        try:
            while True:
                event = await self._stream.next()
                if event is None:
                    break
                self._heard(event)
        except MeshError as error:
            ended = error
        finally:
            self._end(None if self._closing else ended)

    def _heard(self, event: pb.ServeEvent) -> None:
        kind = event.WhichOneof("event")
        if kind in ("published", "updated", "refused"):
            answer = getattr(event, kind)
            waiting = self._pending.pop(answer.request_id, None)
            if waiting is None or waiting.done():
                return
            if kind == "refused":
                waiting.set_exception(_error(answer.code, answer.message))
            else:
                waiting.set_result(answer)
        elif kind == "offered":
            self._offered(event.offered)
        elif kind == "cancel_requested":
            cancel = self._cancels.get(event.cancel_requested.task_id)
            if cancel is not None:
                cancel.set()

    def _offered(self, raw: pb.Task) -> None:
        task_type, handler = self._handlers[raw.type_name]
        cancel = asyncio.Event()
        self._cancels[raw.id] = cancel
        task = asyncio.ensure_future(self._run(raw, task_type, handler, cancel))
        self._tasks.add(task)
        task.add_done_callback(self._tasks.discard)

    async def _run(self, raw: pb.Task, task_type, handler: Handler, cancel: asyncio.Event) -> None:
        try:
            await self._update(raw.id, pb.TASK_STATE_RUNNING)
            done = await self._outcome(raw, task_type, handler, cancel)
            try:
                await self._update(raw.id, pb.TASK_STATE_DONE, **done)
            except MeshError as refused:
                logger.warning("task %s of %s: its end was refused, so it fails: %s",
                               raw.id.hex(), raw.assignee, refused)
                await self._update(raw.id, pb.TASK_STATE_DONE, outcome=pb.OUTCOME_FAILED,
                                   cause=pb.CAUSE_AGENT)
        except MeshError as refused:
            logger.warning("task %s of %s: %s", raw.id.hex(), raw.assignee, refused)
        finally:
            self._cancels.pop(raw.id, None)

    async def _outcome(self, raw: pb.Task, task_type, handler: Handler, cancel: asyncio.Event) -> dict:
        spec = _decode(task_type, raw.spec, None, f"task {raw.id.hex()} of {raw.assignee}")
        if spec is None:
            return {"outcome": pb.OUTCOME_FAILED, "cause": pb.CAUSE_SPEC_UNDECODABLE}
        try:
            result = await handler(OfferedTask(self, raw, spec, cancel), spec)
            detail = b"" if result is None else result.SerializeToString()
        except TaskCancelled:
            return {"outcome": pb.OUTCOME_CANCELLED}
        except asyncio.CancelledError:
            if self._closing or self._ended is not None:
                raise
            logger.exception("task %s of %s: its handler was cancelled", raw.id.hex(), raw.assignee)
            return {"outcome": pb.OUTCOME_FAILED, "cause": pb.CAUSE_AGENT}
        except Exception:
            logger.exception("task %s of %s: its handler failed", raw.id.hex(), raw.assignee)
            return {"outcome": pb.OUTCOME_FAILED, "cause": pb.CAUSE_AGENT}
        return {"outcome": pb.OUTCOME_OK, "detail": detail}

    def _end(self, failed: Optional[MeshError]) -> None:
        self._failed = failed
        self._ended = failed or _error(grpc.StatusCode.CANCELLED, "the Serve stream is closed")
        for waiting in self._pending.values():
            if not waiting.done():
                waiting.set_exception(self._ended)
        self._pending.clear()
        if failed is not None:
            for task in self._tasks:
                task.cancel()


class Mesh:
    """The node behind one meshd. `stub` is the generated stub, for what this
    class does not wrap."""

    def __init__(self, socket_path, *, options=()):
        self.channel = channel(socket_path, asyncio=True, options=options)
        self.stub = MeshStub(self.channel)

    async def close(self) -> None:
        await self.channel.close()

    async def __aenter__(self) -> Mesh:
        return self

    async def __aexit__(self, *_) -> None:
        await self.close()

    async def node(self) -> pb.Node:
        return await _unary(self.stub.GetNode(pb.GetNodeRequest()))

    async def publish(self, entity_id: str, message, *, ttl: float) -> Record:
        """Publishes an entity that takes no task, with `message` as its body."""
        return await self._publish(entity_id, type(message), ttl, body=message.SerializeToString())

    async def delete(self, entity_id: str, message_type, *, ttl: float) -> Record:
        """Publishes the deletion of an entity of `message_type`."""
        return await self._publish(entity_id, message_type, ttl, delete=True)

    async def _publish(self, entity_id, message_type, ttl, **body) -> Record:
        request = pb.PublishEntityRequest(
            id=entity_id, type=_name(message_type), lifetime_ms=_ms(ttl),
            known_types=[_name(message_type)], **body)
        return _record(await _unary(self.stub.PublishEntity(request)), _known(message_type))

    async def entities(self, pattern: str, *types) -> list:
        """The records this node holds whose ids `pattern` matches."""
        known = _known(*types)
        request = pb.ListEntitiesRequest(pattern=pattern, known_types=list(known))
        listed = await _unary(self.stub.ListEntities(request))
        return [_record(raw, known) for raw in listed.records]

    def subscribe(self, pattern: str, *types) -> Subscription:
        """The records `pattern` matches as held now, then `Synced`, then each change."""
        known = _known(*types)
        call = self.stub.Subscribe(pb.SubscribeRequest(pattern=pattern, known_types=list(known)))
        return Subscription(call, known)

    async def run_task(self, assignee: str, spec, *, entity=None, ttl: float, wait: Optional[float] = None,
                       feedback=None, result=None) -> TaskRun:
        """Creates a task for `assignee` and returns once it is created. `entity`
        is the assignee's class; `wait` bounds the wait for its record."""
        request = pb.RunTaskRequest(
            assignee=assignee, task_type=_name(type(spec)), entity_type="" if entity is None else _name(entity),
            lifetime_ms=_ms(ttl), spec=spec.SerializeToString(), wait_ms=0 if wait is None else _ms(wait))
        types = _TaskTypes(type(spec), feedback, result)
        return await _task_run(self.stub, self.stub.RunTask(request), types)

    async def watch_task(self, task_id: bytes, *, spec=None, feedback=None, result=None) -> TaskRun:
        """Follows a task this node holds, such as one whose run ended with the client."""
        types = _TaskTypes(spec, feedback, result)
        call = self.stub.WatchTask(pb.WatchTaskRequest(task_id=task_id, known_types=types.names))
        return await _task_run(self.stub, call, types)

    def serve(self, entity_id: str, entity_type, handlers: Mapping[Any, Handler]) -> Serving:
        """Serves an entity while its block runs, each task offered running as
        `await handlers[TaskType](task, spec)`."""
        return Serving(self.stub, entity_id, entity_type, handlers)


def connect(socket_path, *, options=()) -> Mesh:
    """The node behind the meshd that serves on `socket_path`; nothing is sent
    until the first call."""
    return Mesh(socket_path, options=options)

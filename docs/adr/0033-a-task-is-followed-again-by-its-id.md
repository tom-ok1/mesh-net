# 0033: A task is followed again by its id

Status: proposed, implemented. Amends ADR 0027 (the service of mesh.proto).

## Context

Through meshd a client learns how a task goes only from the stream of `RunTask`.
Ending that stream does not cancel the task, but nothing gave the task back: a
client that restarted, or whose stream broke, could cancel the task by its id and
never read it again. The node itself holds every task it authored or owns, and
coordination-node already shows them to a Rust embedder (`tasks`, `watch_tasks`).

The owner asked for the smallest thing that closes this: take the stream up again.

## Decision

- mesh.proto gains `WatchTask(WatchTaskRequest) returns (stream Task)`. It takes a
  task id and the names that fill `type_name`, and streams the task as this node
  holds it now, then each change until DONE, as `RunTask` does after its creation.
  A DONE task is sent once and the stream ends.
- It serves any task the node holds, as author or as owner of the assignee. A task
  it does not hold is `NOT_FOUND`, a malformed id `INVALID_ARGUMENT`.
- coordination-node gains `CoordinationHandle::follow_task_raw(id)`, which returns
  a `RawTask` over a task already held, or `None`. It opens its watch of the node's
  task changes before it reads the task, so no change falls between.
- No new state and no change to the protocol between nodes: the stream shows what
  this node already holds.

## Consequences

- A client that restarts keeps the ids of its tasks and calls `WatchTask` for each.
- It covers what the node remembers and nothing more. The node forgets a task a
  retention period (60 s) after DONE, and the author forgets one 60 s after it was
  reported lost, which happens after the owner was unreachable for 60 s (ADR 0021).
  A restart of the node, meshd included, forgets every task. A longer memory, or
  asking the owner, would be another decision and a change to the protocol.
- A task that a client never took the id of cannot be found again; listing the
  tasks a node holds is not part of this.

## Enforced by

- meshd test `a_task_is_followed_again_by_its_id_after_its_run_task_stream_ended`
  (two nodes over real sockets): the author's client drops its `RunTask` stream,
  the owner moves the task to RUNNING, a new client follows it by id from RUNNING
  to DONE with its detail and name; the owner's node follows it as well; a DONE task
  is read once; an unknown id is `NOT_FOUND` and a malformed one `INVALID_ARGUMENT`.

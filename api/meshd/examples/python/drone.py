"""A client of meshd in Python, written against the generated stubs only (docs/adr/0027).

Its types are the protobuf messages of acme.proto: acme.Drone, acme.GoTo,
acme.Progress and acme.Arrived.

  drone.py serve <socket> <id>        serves a drone: publishes it every second and
                                      flies each acme.GoTo it is offered, reporting
                                      progress, until interrupted.
  drone.py run <socket> <id> <x> <y>  waits for the drone, prints its record, sends
                                      it to (x, y) and prints each step of the task.

Generate the stubs (pip install grpcio grpcio-tools), from the repository root:

  python -m grpc_tools.protoc -I api/api-grpc/proto -I api/meshd/examples/python \
      --python_out=<stubs> --grpc_python_out=<stubs> mesh/v1/mesh.proto acme.proto

then run it with the stubs on the path:

  PYTHONPATH=<stubs> python api/meshd/examples/python/drone.py serve <socket> drone/7
"""

import queue
import sys
import threading
import time

import grpc
from google.protobuf import text_format

from acme_pb2 import Arrived, Drone, GoTo, Progress
from mesh.v1 import mesh_pb2 as pb
from mesh.v1.mesh_pb2_grpc import MeshStub

# A type is the full name of its protobuf message: "acme.Drone".
DRONE = Drone.DESCRIPTOR.full_name
GOTO = GoTo.DESCRIPTOR.full_name


def show(message):
    return f"{message.DESCRIPTOR.name} {{ {text_format.MessageToString(message, as_one_line=True)} }}"


def connect(socket):
    # gRPC's C core sends the socket path, percent-encoded, as the :authority header,
    # and meshd's HTTP/2 server rejects a "%" there (RST_STREAM, INTERNAL). Name an
    # authority instead: meshd ignores its value.
    channel = grpc.insecure_channel("unix:" + socket, options=[("grpc.default_authority", "localhost")])
    return MeshStub(channel)


def serve(socket, entity_id):
    mesh = connect(socket)
    print(f"serve: node {mesh.GetNode(pb.GetNodeRequest()).id.hex()}", flush=True)

    # Serve is a two-way stream: what we put on this queue is sent, in order.
    requests = queue.Queue()
    request_ids = iter(range(1, 2**64))
    requests.put(pb.ServeRequest(open=pb.Open(entity_id=entity_id, entity_type=DRONE, task_types=[GOTO])))
    drone = Drone(name=entity_id, battery=87)

    # Nothing is retransmitted: a reader that subscribes later sees the drone only
    # at its next publish, and every reader forgets it after lifetime_ms.
    def publish_every_second():
        while True:
            body = drone.SerializeToString()
            requests.put(pb.ServeRequest(publish=pb.Publish(request_id=next(request_ids), lifetime_ms=5000, body=body)))
            time.sleep(1)

    def update(task_id, state, outcome, detail):
        requests.put(pb.ServeRequest(update=pb.Update(
            request_id=next(request_ids), task_id=task_id, state=state, outcome=outcome,
            detail=detail.SerializeToString())))

    threading.Thread(target=publish_every_second, daemon=True).start()
    for event in mesh.Serve(iter(requests.get, None)):
        kind = event.WhichOneof("event")
        if kind == "opened":
            accepts = [t.type_name for t in event.opened.accepts]
            print(f"serve: opened {event.opened.entity_id} as {DRONE}, accepting {accepts}", flush=True)
        elif kind == "offered":
            task = event.offered
            goto = GoTo.FromString(task.spec)
            print(f"serve: offered {task.type_name} {task.id.hex()} {show(goto)}", flush=True)
            update(task.id, pb.TASK_STATE_RUNNING, pb.OUTCOME_UNSPECIFIED, Progress(percent=50))
            update(task.id, pb.TASK_STATE_DONE, pb.OUTCOME_OK, Arrived(x=goto.x, y=goto.y))
        elif kind == "updated":
            task = event.updated.task
            print(f"serve: updated {task.id.hex()} to {pb.TaskState.Name(task.state)} "
                  f"{pb.Outcome.Name(task.outcome)}", flush=True)
        elif kind == "refused":
            print(f"serve: refused {text_format.MessageToString(event.refused, as_one_line=True)}", flush=True)
        elif kind == "cancel_requested":
            print(f"serve: cancel requested for {event.cancel_requested.task_id.hex()}", flush=True)


def run(socket, entity_id, x, y):
    mesh = connect(socket)
    print(f"run: node {mesh.GetNode(pb.GetNodeRequest()).id.hex()}", flush=True)

    # known_types: meshd fills type_name in each record whose kind is one of these.
    for event in mesh.Subscribe(pb.SubscribeRequest(pattern=entity_id, known_types=[DRONE, GOTO])):
        if event.WhichOneof("event") == "changed" and event.changed.type_name == DRONE:
            record = event.changed
            break
    else:
        sys.exit("the subscription ended")
    accepts = [t.type_name for t in record.accepts]
    print(f"run: {record.id} is {record.type_name} from {record.owner.hex()}, version {record.version}, "
          f"accepting {accepts}: {show(Drone.FromString(record.body))}", flush=True)

    steps = mesh.RunTask(pb.RunTaskRequest(
        assignee=entity_id, task_type=GOTO, entity_type=DRONE, lifetime_ms=30000,
        spec=GoTo(x=x, y=y).SerializeToString(), wait_ms=10000))
    for task in steps:
        if task.state == pb.TASK_STATE_RUNNING:
            detail = show(Progress.FromString(task.detail))
        elif task.state == pb.TASK_STATE_DONE:
            detail = show(Arrived.FromString(task.detail))
        else:
            detail = ""
        print(f"run: {task.type_name} {task.id.hex()} {pb.TaskState.Name(task.state)} "
              f"{pb.Outcome.Name(task.outcome)} {detail}", flush=True)


def main():
    match sys.argv[1:]:
        case ["serve", socket, entity_id]:
            serve(socket, entity_id)
        case ["run", socket, entity_id, x, y]:
            run(socket, entity_id, int(x), int(y))
        case _:
            sys.exit("usage: drone.py serve <socket> <id> | drone.py run <socket> <id> <x> <y>")


if __name__ == "__main__":
    try:
        main()
    except KeyboardInterrupt:
        sys.exit(130)

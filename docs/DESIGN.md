# Design

The principles a change is held to. harness/arch.toml has the boundaries of the crates,
docs/rules.md what enforces them, and a pull request why one change was made as it was.

## The logic is a state machine, and what runs it is thin

What a node decides is decided in messaging-proto and coordination-proto. They take time,
randomness and what happened as inputs, and give what to do as outputs. messaging-runtime
only carries out: sockets, tasks, the clock, the log.

The simulator and the real node run the same state machine, so the less a driver decides,
the more a simulation says about the real thing. When the two differ, either a driver holds
logic that belongs in the state machine, or the simulator's model of the network is wrong.
Fix that first, and the behaviour after it.

## Messaging delivers, coordination is an application on it

Messaging knows nodes, routes, topics, requests and bytes. Coordination knows entities and
tasks, and uses messaging as any other application could. All it needs of messaging is the
port `Messaging` in `model/`, and `coordination_node::start_on` takes anything that
implements it. No second implementation is kept to show that: what matters is that
coordination assumes nothing of how this one works.

- A need of coordination that messaging could meet for any application goes into the port.
  One that only makes sense for entities or tasks stays in coordination.
- Coordination relies on what the port promises, not on how this messaging layer does it.
  `model-testkit` holds the tests of those promises.
- Scale is messaging's to guarantee. Coordination is not simulated at a hundred nodes;
  messaging is, with each kind of traffic coordination gives it: published messages for
  entities, requests, responses and notifications for tasks. What coordination itself
  holds as entities and tasks grow in number is a test of its state machine, without a
  network.

## Each layer of tests answers a question of its own

| Layer | Question | Where |
|---|---|---|
| State machine | Is each decision right, for every input a generator can make? | tests of messaging-proto and coordination-proto |
| Simulation | Does a large mesh keep its promises in every DDIL condition we can think of? | messaging-sim, `cargo xtask simulations` |
| In-process DDIL | Does an application see the promises of the whole stack kept? | `cargo xtask ddil` |
| Real links | Do the runtime, QUIC and discovery do what the models assume? | tests of messaging-runtime, messaging-link-quinn, messaging-node, coordination-node and meshd |
| Netns DDIL | What did we not think of? | `cargo xtask ddil-netns` |

- **Known conditions belong in the simulator.** It is where to cover them all: simulated
  time makes it fast, a seed makes a failure repeat, and a hundred nodes fit in a process.
- **The netns run looks for the unknown.** It is slow and does not repeat, so do not grow
  it to cover what the simulator can. When it finds something, teach the simulator that
  condition, reproduce it there with a seed, and then fix it.
- **Speed is part of the guarantee.** A simulation too slow to run on every pull request
  guards nothing. Make it faster before you play fewer seeds or nodes.
- **A test that no mutant fails is not a test.** Change the line a test is about and see it
  fail. If a mutant of a promise survives every test, a test is missing. If a test
  catches nothing, make it assert more, or propose its removal (R-101).

## Where the code is not there yet

Take a line out when it stops being true.

- The simulations of a hundred nodes that move, fade and fail send requests and
  notifications, and no published message. Those of published messages at that size send
  one at a time over a mesh at rest. So nothing shows yet that messaging carries the
  entities of a large mesh in DDIL conditions.
- Mutants are made by hand, for the lines of a change. Nothing measures which tests of the
  rest of the code catch none.

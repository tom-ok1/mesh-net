---
name: verify-task-lifecycle
description: Check every order of events, within stated bounds, for one task between an author and an owner, by running the real coordination-proto Engine on both sides of an exhaustive search (tests/lifecycle.rs). Use after any change to how a task is created, offered, updated, cancelled, answered, timed out, made lost or forgotten after retention (coordination-proto engine.rs, wire.rs, types.rs), after a change to how messaging hands over request copies or computes their remaining time, when a test or reviewer asks whether a late Create, Cancel or status can revive or contradict a task, or to reproduce one of its findings.
---

# verify-task-lifecycle

`coordination/coordination-proto/tests/lifecycle.rs` builds one author and one owner,
each a real `coordination_proto::Engine`, and tries every order of the events that can
happen to one task, within the bounds below, breadth first. Between the engines it
plays the messaging contract that `tests/contract.rs` states. After every step it
checks six properties. A broken property comes back as its shortest trace, written in
the engine's own words.

This is bounded model checking on the real code, not TLA+: no hand model of the engine
can drift from it. What is hand-written is the environment (messaging, the agent, the
clock). The `/statechart` skill reads TLA+ results only, so it does not apply here.

## Run it

    cargo nextest run -p coordination-proto --test lifecycle

There are two tests, one per set of bounds. They run in parallel and take about 40 s
in all: about 30 s for `exact`, a little under 40 s for `wire`, on an M-series Mac in
the dev profile. Use `-E 'test(exact)'` or `-E 'test(wire)'` to run one. Both run
in `cargo xtask check` and in CI.

**Expected result at the sync commit: both pass**, with the four entries of
`KNOWN_FINDINGS` (see Findings). A pass means that every property not listed there
holds in every state the search reached, that each listed one is broken only after
a copy reached an owner that had already forgotten the task, and that the search
reached every `Witness`, so none of the passes is vacuous.

## The properties

| `Property` | Promise | Harm when broken |
|---|---|---|
| `OfferedOnce` | The owner offers a task to its agent at most once, even after it forgot the task. | The work runs twice. |
| `NoOfferAfterCancel` | Once the owner has handled the author's Cancel (counted from the moment it starts handling it), it never offers the task. | A cancelled task starts anyway. |
| `OwnerEndIsFinal` | While the owner holds a task that ended, its end never changes. | The owner reports two ends for one run. |
| `CancelledOnlyOnRequest` | The owner ends a task `Cancelled` only after the author called `cancel_task`. | The author sees a cancel nobody asked for. |
| `AuthorNeverGoesBack` | The author's state never moves back, and never changes once it ended. | The application sees a finished task restart or change outcome. |
| `AuthorReportsTheOwnersEnd` | An end the author reports is the first end the owner reached. | The author acts on an outcome that did not happen, for example retrying work that finished. |

The checks sit in `World::owner_event` (the owner's `TaskOffered` and `TaskChanged`
events) and `World::check_author` (`Engine::task` at the author after every step).

## Bounds and what they leave out

Two `Bounds`, `EXACT` and `WIRE`:

| | `EXACT` ("exact remaining") | `WIRE` ("1 s on the wire") |
|---|---|---|
| Task lifetime | 90 s (longer than retention, so `forget_at`'s `.max(self.deadline)` matters) | 60 s |
| Horizon | 270 s | 180 s |
| Time step | 30 s, or the next request deadline or engine timer if sooner; time snaps back to the 30 s grid | same |
| Copies handed over per request | 2 | 2 |
| Reachability notices to the author | 2 (Unreachable, then Reachable) | 0 |
| A copy's remaining time | exact; never handed over at or after its deadline | exact before the deadline; at or after it, a copy that left a node less than 1 s before can still arrive, carrying the time it had when it left |

In both, the search may hand over, in any order:
- request copies, each answered by the receiving engine;
- one answer per request (a response older on the channel than one already handed
  over comes as `Answered { payload: None }`);
- notifications (dropped when stale on the channel);
- request timeouts, and each engine's `handle_timeout` once `poll_timeout` is due;
- the agent's `update_task`: `Running`, `Done(Ok)`, one `Running` with a new detail,
  and `Done(Cancelled)`, which the engine must refuse unless a cancel was requested;
- the author's `cancel_task`, once.

Any message may also never arrive.

Left out, so a pass says nothing about them:
- More than one task, more than one author or owner, and an author that owns its own task.
- Restarts: no `Restarted` or `ChannelPeerRestarted` events, and no engine replaced.
  `contract.rs`, the engine test
  `a_cancel_before_any_status_that_reaches_a_restarted_owner_before_it_publishes_again_stops_the_task`
  and coordination-sim cover these.
- The entity expiring or being republished. Its lifetime is far past the horizon.
- A copy that arrives *early* with more time than it has left. Only the late case is
  modelled, and only in `WIRE`.
- Times between grid points other than deadlines and timers, wire times other than
  1 s, and more than two copies of one request.
- Liveness. Nothing checks that a task eventually ends or is forgotten.
  `contract.rs`'s `once_faults_stop_...` test covers part of that.
- `Engine::request_refused`, which coordination-node calls when messaging refuses a
  request. It ends the request as a timeout does, which the search covers.
- While a finding is listed in `KNOWN_FINDINGS`, a new break of the same property
  under the same bounds is masked by it if it happens anywhere after a copy reached an
  owner which had forgotten the task, even when that copy did not cause it. A break by any other route still fails. When you change
  `on_cancel`, `on_create`, `store_owned` or `forget_at`, remove the entries one at a
  time and read the trace each one prints. It must still be the finding described
  below.

## Findings (open at the sync commit)

Both are in the current engine. They are not modelling errors: each trace below is a
sequence the messaging contract allows. To see a trace, remove its entry from
`KNOWN_FINDINGS` in `tests/lifecycle.rs`. The test then fails and prints the trace.
Put the entry back afterwards.

**F1, `EXACT` / `AuthorReportsTheOwnersEnd`: a late Cancel turns a finished task into
Cancelled at the author.**
1. At t=0 the owner handles the Create and answers `Status(Pending)`.
2. The agent calls `update_task(Done(Ok))`.
3. The answer and the owner's Done request never reach the author.
4. The author calls `cancel_task`. Because it never heard a status, the Cancel carries
   `before_status: true`. Its deadline is `TASK_CANCEL_DEADLINE_MS`, or the task's
   remaining lifetime if that is longer and the Create still waits for its answer.
5. The owner's Done request times out, and `handle_timeout` forgets the task:
   `Owned::forget_at` is `max(done + TASK_RETENTION_MS, deadline)`.
6. A copy of the Cancel then reaches the owner. `on_cancel` finds no record, and since
   `before_status` is set it calls `store_owned(.., cancelled: true)`: a new
   `Done(Cancelled)`.
7. The owner answers the Cancel with `Status(Done(Cancelled))`. The author applies it,
   because its task is still Live or Lost, not Done, and reports Cancelled. The work
   finished Ok.

The code involved: `on_cancel`, `store_owned`, `Owned::forget_at`, and the cancel
deadline in `cancel_task`. The Cancel can outlive the owner's record of the task.

**F2, `WIRE` / `OfferedOnce`, `NoOfferAfterCancel`, `AuthorReportsTheOwnersEnd`: a
Create copy late by its time on the wire revives a forgotten task.**
1. The owner stores the task from the Create, which carries the full 60 s.
2. The task ends: the agent finishes it, or a Cancel that arrived first stored it
   `Done(Cancelled)`.
3. At t=60s the owner's Done request times out and the owner forgets the task, since
   `forget_at` is `max(0 + 60 s, 60 s)`.
4. A copy of the Create that left the author at 59.999 s then arrives with 1 ms left.
   `on_create` finds no record and stores the task `Pending` again, and the owner
   emits `TaskOffered` a second time.

The second offer happens whether or not the author already heard the end: an engine
sequence where the author is `Done(Ok)` before the late copy arrives still revives the
task at the owner. If the author has not heard an end, it then also applies an end
the owner did not first reach, for example `Done(Failed(Expired))` once the revived
task runs out of time.
`Owned::forget_at` guards against late copies only up to the deadline the owner
computed from the first copy's `remaining`, and messaging does not count link time in
`remaining` (it recomputes it per hop in `messaging-proto/src/node/queue.rs`).

`tests/contract.rs` does not see either finding: its T2 counts offers only while the
owner holds the task, and it resets on `CloseChannel`.

Do not fix these as part of a change to this skill, and do not weaken a property or a
bound to make them pass. A fix is a product change for the user to decide on.

## Does my change touch the verified code?

Covered code, and the sync commit at which the verification was last confirmed to
describe it:

**Sync commit: `82ac0b62e3c8dea37927cbb73e20d5fc660ee08f`**

- `coordination/coordination-proto/src/engine.rs`:
  - entry points: `create_task`, `cancel_task`, `update_task`, `handle_event` (its
    `Request`, `Answered`, `TimedOut`, `Notification`, `Unreachable` and `Reachable`
    arms), `handle_reachable`, `handle_timeout`, `poll_timeout`, `request_sent`;
  - private helpers: `on_create`, `on_cancel`, `on_done_request`, `store_owned`,
    `owner_cancel`, `fail_overdue`, `apply_status`, `make_lost`, `request_timed_out`,
    `abandon`;
  - state: `Owned`, `OwnedPhase`, `Authored`, `Phase`, `Requests`, the `TASK_*`
    constants.
- `coordination/coordination-proto/src/wire.rs`: `Create`, `Cancel`
  (`before_status`, `remaining_ms`), `TaskStatus`, `Message`.
- `coordination/coordination-proto/src/types.rs`: `TaskState`, whose derived order is
  what `AuthorNeverGoesBack` compares, and `Outcome`.
- The environment it assumes:
  - `messaging/messaging-proto/src/node/channel.rs` `deliver_here`: every request copy
    is handed over, even a stale one, and responses and notifications are numbered per
    channel;
  - `messaging/messaging-proto/src/node/queue.rs`: `remaining_ms` is recomputed when a
    copy leaves a queue, and a copy is dropped at 0;
  - `messaging/messaging-proto/src/node/request.rs`: retransmissions until the deadline;
  - `coordination/coordination-node/src/lib.rs`: outputs are drained and
    `request_sent` is called right after each `Output::Request`.

To see what changed since the sync commit:

    git diff --stat 82ac0b62e3c8dea37927cbb73e20d5fc660ee08f -- coordination/coordination-proto/src messaging/messaging-proto/src/node/channel.rs messaging/messaging-proto/src/node/queue.rs messaging/messaging-proto/src/node/request.rs coordination/coordination-node/src/lib.rs

The command leaves out `lifecycle.rs` itself: that file was added after the sync
commit, so it would always be listed. If the command lists anything, run the check. Then read the changed lines against the
environment above. Move the sync commit forward, here and in nowhere else, only after
you have confirmed that `lifecycle.rs` still describes the code at the new commit:
same promises, same messaging behaviour, and every new event or `Output` that touches
a task either modelled or listed under "Left out".

## When it fails

Each failure names the bounds, the property, and whether a copy reached an owner that
had forgotten the task. Then it gives the shortest trace: numbered steps in the
engine's words, such as "the owner handles a copy of the author's Cancel(before_status:
true, ...) and answers Status(Done(Cancelled))".

Decide whether it is a defect or a modelling error. Check each step against the code
and the contract:
- Can messaging really do that step? Compare with `contract.rs`'s comment on `Model`
  and the messaging files above. For example, a copy handed over after its deadline
  with time left is allowed only in `WIRE`, and only within 1 s.
- Would the agent or application really do it? The agent only calls `update_task`,
  and the author only calls `cancel_task`.
- Does each step map to one engine call, made at the time shown?

If a step is impossible, the environment in `lifecycle.rs` is wrong. Fix it, say why
in the commit message, and run the mutants again. If every step is possible, it is a
defect: report it with the trace, and write a failing engine test before any fix
(AGENTS.md). Never weaken a property or a bound to make it pass.

Other messages:
- "the search stopped after 1500000 states": the change made the state space grow.
  Either a new loop of events (a defect such as a task revived over and over), or new
  legitimate choices. Find out which before you touch `MAX_STATES` or the bounds.
- "never reached `<Witness>`": the search no longer reaches a state that a property
  depends on, so a pass would be vacuous. Usually the environment no longer drives the
  engine the way it should.
- "the known finding ... no longer reproduces": the engine changed so that a finding
  is gone. Confirm that it is fixed and not just hidden. Then remove the entry from
  `KNOWN_FINDINGS` and its section from this skill.

## When the behaviour changes on purpose

- If a promise changes (for example, the owner may now offer a task again after
  forgetting it), change the property in `lifecycle.rs` and the table above in the same
  commit. Say why in the commit message, and get the human to agree first: that is a
  weaker check (R-101).
- If there is a new event, output or engine entry point for tasks, add it to
  `World::actions`, `World::apply` and `World::drain`, or list it under "Left out".
- If a fix removes a finding, the test fails and asks you to remove the entry. Do that,
  and remove its section here.
- After any change to `lifecycle.rs` itself, run the mutants below again. Each must
  still be caught.

## Proof that it can fail

At the sync commit, each of these one-place breaks of `engine.rs` makes
`-E 'test(exact)'` fail on the listed property. Some also fail others, or stop at the
state limit while still printing the breaks they found:

| Break in `engine.rs` | Property that fails |
|---|---|
| `on_create`: drop the `if let Some(held) = self.owned.get(&task)` block | `OfferedOnce`, `NoOfferAfterCancel`, `OwnerEndIsFinal`, `AuthorReportsTheOwnersEnd` |
| `Owned::forget_at`: drop `.max(self.deadline)` | `OfferedOnce`, `NoOfferAfterCancel` |
| `on_cancel`: `store_owned(.., cancel.remaining_ms, false)` instead of `true` | `NoOfferAfterCancel`, `OfferedOnce` |
| `owner_cancel`: let the `Pending` arm also take `OwnedPhase::Done { .. }` | `OwnerEndIsFinal`, `AuthorReportsTheOwnersEnd` |
| `update_task`: allow `Running` to `Done(Cancelled)` without `cancel_requested` | `CancelledOnlyOnRequest` |
| `apply_status`: drop the `Phase::Done` / `StatusDrop::AfterDone` refusal | `AuthorNeverGoesBack` |
| `on_cancel`: drop the `if let Some(held) = self.owned.get(&task)` block | `OwnerEndIsFinal`, `AuthorReportsTheOwnersEnd` |

To redo one: edit `engine.rs`, run the `exact` test, and see it fail. Then restore
the file with `git checkout -- coordination/coordination-proto/src/engine.rs`, but
only when the file had no other changes of yours, and run the test again to see it
pass.

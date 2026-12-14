---
name: formal-verification
description: Guide an interactive Task Lifecycle walkthrough or decide whether a mesh protocol change needs a formal model. Sketch its transitions, check the specification and replay traces against the real Rust implementation.
---

# Verify a protocol change

Use a model when all three answers are yes.

1. Can changing event order, retries, time or failure alter an externally visible result?
2. Would a wrong result break a named promise, and can you describe a combination existing tests leave open?
3. Can you bound the actors and inputs, state the property independently of the Rust code, and observe the result through its public API?

Otherwise use the smallest direct check. Test a codec with examples or proptest, a socket with integration tests, and throughput under load. For an existing model, update it only if its contract changes. Skip unrelated tasks without adding paperwork.

## Start an interactive walkthrough from scratch

1. Ask the user what outcome matters and which failure must be prevented. Wait for their answer. Treat code and tests as evidence of current behavior. The example below teaches the tools and establishes no product requirements.
2. Sketch the whole lifecycle in chat before selecting a slice. For Task, show both Author and Owner, the messages between them and open questions. Distinguish observed behavior from proposed guarantees. Discuss one unresolved choice at a time and revise the diagram with the user.
3. Ask the user to confirm the diagram, assumptions and forbidden and allowed traces. Pause here before writing Quint or changing Rust. Apply the decision rule above to the agreed behavior. Only then choose any smaller models needed for tractable checks.
4. Walk through the checks below with the user. Show a counterexample and let the user interpret it before changing the contract. Keep new specifications separate from examples.

## Review the contract first

Put the promise, exclusions and a Mermaid stateDiagram-v2 in the PR before implementation. Label edges with inputs, guards and visible effects. Include duplicates, ignored events and expiry. Name one forbidden trace and one allowed boundary case. Resolve ambiguous edges with the user before treating them as requirements.

## Check and replay

1. In formal/ write named Quint actions, an independent safety property and a witness that reaches each critical edge. Record bounds and assumptions. Keep liveness claims separate and name fairness assumptions.
2. Check the model before changing Rust. Break one rule and keep the counterexample in the PR. Restore it. For a bug, reproduce it in a failing Rust test first.
3. Drive the public API from the same actions. Compare replies, events and state after each step, including absent outputs. Never compute expected answers in the driver. Keep tools and dependencies inside formal/.
4. On mismatch, save the shortest trace, seed and tool versions. Check the adapter, contract and implementation separately. Review any change to properties, bounds or observations. Replay the failure as a named regression.
5. Demonstrate that a Rust mutation fails replay. Restore it. Report the commands, bounds and uncovered cases in the PR. Run the normal repository checks too. A bounded model check covers only its model. Replay covers only the traces run.

## Run the example against the current Engine

`formal/examples/task.qnt` and `formal/tests/task_example.rs` demonstrate the mechanics of replay. Do not use this slice as the starting requirements for Task Lifecycle.

For example, one owner receives a valid Cancel before Create. The assignee remains available. Done can be acknowledged on either side of the deadlines.

```mermaid
stateDiagram-v2
    [*] --> Absent
    Absent --> Cancelled: pre-status Cancel / send Done
    Cancelled --> Cancelled: Create / reply Cancelled without offer
    Cancelled --> Cancelled: duplicate Cancel / no second Done
    Cancelled --> Cancelled: receipt or early timeout
    Cancelled --> Forgotten: timeout at or after both deadlines with Done resolved
    Forgotten --> Pending: valid Create / offer once
    Pending --> Pending: duplicate Create / no offer
```

From the repository root run `formal/check` with Rust, cargo-nextest, Node.js with npm and a JDK on PATH. The first run downloads Quint, its evaluator and the model checker. The command checks the three witnesses, explores the finite model with TLC and replays named and generated traces with Quint Connect. The separate workflow runs on relevant pull requests and on manual dispatch.

The model samples time around 5, 60 and 90 seconds. Each tick invokes the timer. It stops advancing time after forgetting. It excludes restarts, invalid inputs, the network and running tasks. A Create after forgetting probes the owner API with a positive remaining lifetime. It makes no claim that a network would deliver an expired request.

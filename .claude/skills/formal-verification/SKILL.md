---
name: formal-verification
description: Walk through Task Lifecycle or another protocol from user goals to a reviewed state diagram. Select a verification method and check the agreed behavior.
---

# Design a protocol with the user

## Start from scratch

1. Ask what the user needs to accomplish and which outcome must never happen. Wait for their answer. Do not import requirements from earlier demonstrations. Read code and tests as evidence of current behavior only.
2. Sketch the whole lifecycle in chat with Mermaid `stateDiagram-v2`. For Task Lifecycle, show both Author and Owner and the messages between them. Mark proposed guarantees and unresolved edges separately from observed behavior. Label each edge with the input, guard and visible effect.
3. Discuss one open choice at a time. Revise the diagram with the user. Include ignored events, duplicates, expiry and failure when relevant. Walk through an allowed boundary case and a forbidden trace.
4. Ask the user to confirm the diagram, assumptions, exclusions and traces. Wait before writing Quint or changing Rust. Put the confirmed promises and diagram in the PR before implementation. Only now consider splitting the model.

## Select a check

For a proposed new guarantee, run `python3 .claude/skills/formal-verification/decide.py` from the repository root. Use the reviewed facts below. Leave uncertain inputs unset. Show the command and result in chat so the user can reproduce the decision.

| Flag | Evidence for the value |
| --- | --- |
| --interaction | Identify a pair of traces where order, retry, time or failure changes an observable result. Use the corresponding keyword or `none` if the result is independent of these factors. |
| --gap | Use `uncovered` for a named interaction that existing checks do not assert, or `covered` if you can name the check that covers it. |
| --property | Use `independent` if the user can state the required result without referring to implementation internals, otherwise `missing`. |
| --domain | Use `bounded` if you can list finite actor and input domains and bound state or trace length while retaining the risk, otherwise `unbounded`. |
| --observation | Use `public` if a public API exposes the result for replay, otherwise `unavailable`. |

Follow the command's result. `DIRECT` means use an existing check or the smallest appropriate test. `CLARIFY` means resolve missing facts and rerun. `MODEL_ONLY` means check the specification and report the gap in implementation evidence. `MODEL_AND_REPLAY` adds Rust conformance testing. This selects new work. Keep existing checks.

## Walk through verification

1. Keep Quint, tools and any replay dependencies in a separate workspace outside the product dependency graph. Write named actions, an independent safety property and a witness for each critical edge. Record bounds. State fairness assumptions separately for liveness.
2. Check the specification before implementing. Temporarily break a rule, show the counterexample to the user and restore the rule. For a bug, reproduce it with a failing Rust test before fixing it.
3. For replay, use Quint Connect to drive the public Rust API. Compare replies, events and observable state after each step, including absent outputs. Keep expected results in Quint. Verify a Rust mutation fails replay and restore it.
4. On mismatch, preserve a minimal trace, seed and tool versions. Check the adapter, specification and implementation separately. Discuss any contract change with the user. Replay the failure as a regression.
5. Run the normal repository checks. Report commands, results and uncovered cases in the PR. Distinguish model coverage from the traces replayed against Rust.

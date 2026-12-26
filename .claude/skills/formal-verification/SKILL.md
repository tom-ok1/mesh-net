---
name: formal-verification
description: Decide when to use formal verification. Work with the user to define properties, review assumptions, check a specification and compare it with an implementation.
---

# Review and verify a property with the user

## Select a check

Use a formal model when all three answers are yes.

1. Can combinations of inputs, states, event order, timing or failures affect the guarantee?
2. Would a wrong result break a named promise, and can you describe a case existing checks leave open?
3. Can you state the property independently of the implementation and check it under explicit assumptions, using a bounded model or a proof?

Otherwise use the smallest direct check that covers the risk. For an existing model, update it only if its contract changes. Skip unrelated work without adding paperwork.

## Start from scratch

1. Ask what the user needs to accomplish and which outcome must never happen. Wait for their answer. Treat existing code and tests as evidence of current behavior only.
2. Show the whole behavior in chat before choosing a smaller scope. For stateful systems, draw a Mermaid `stateDiagram-v2` with inputs, guards and visible effects. Show participants and messages when relevant. For input/output properties, use a table or formula with preconditions, expected results and boundary cases.
3. Distinguish observed behavior, proposed guarantees and open questions. Discuss one unresolved choice at a time. Revise the representation with the user and walk through an allowed boundary case and a forbidden outcome.
4. Ask the user to confirm the properties, assumptions, exclusions and examples. Wait before formalizing or changing the implementation. Write down the agreed promises and representation before you implement; they go in the commit message, or in the PR if there is one. Only then decide how to split the model.

## Walk through verification

1. Choose a method that fits the property. Keep verification tools and dependencies outside the product dependency graph. For state machines, define actions, invariants and witnesses for critical transitions. For input/output relations, specify the domain and check the required relation. Record bounds and any fairness assumptions.
2. Check the specification before implementing. Temporarily break a rule, show the counterexample to the user and restore the rule. For a bug, reproduce it with a failing test before fixing it.
3. When the implementation exposes the relevant behavior, compare it with the specification. For Quint and Rust, use Quint Connect to drive the public API and compare observable results after each step, including absent outputs. Keep expected results in the specification. Verify that an implementation mutation fails the comparison and restore it.
4. On mismatch, preserve a minimal counterexample, tool versions and any seed. Check the adapter, specification and implementation separately. Discuss contract changes with the user. Keep a regression case.
5. Run the normal repository checks. Report commands, results and uncovered cases in the commit message, or in the PR if there is one. Distinguish what was proved, what was checked within bounds and what was exercised against the implementation.

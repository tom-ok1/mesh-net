# Architecture Decision Records

An ADR records a decision as it was made: the context of its day and why. It is not
maintained. Once accepted it is never edited, and it is allowed to go stale. What is
true now lives in docs/architecture.md, docs/rules.md and the code; read an ADR for
why, not for how things are.

- One file per decision: `NNNN-kebab-title.md` with sections
  Status / Context / Decision / Consequences / Enforced by.
- Status is `proposed` while the decision is being designed, and the ADR may be
  edited freely. The owner accepts it by setting Status to `accepted`; that is its
  last edit.
- A decision that changes an accepted one is a new ADR. Its Status names what it
  amends or supersedes ("Amends ADR 0010: ..."). The older ADR is not edited, not
  even to point forward: to find what changed ADR NNNN, search for "ADR NNNN".
- An ADR does not track its implementation. Progress is in the commit history.
- "Enforced by" lists the rule IDs (docs/rules.md) that kept the decision true when
  it was accepted. A decision nothing enforces will drift; say so if that is accepted.

ADRs written before this rule kept their Status up to date and point forward to the
ADRs that amend them. Those lines are frozen with the rest. ADRs 0001 to 0018, 0020
to 0022 and 0025 are accepted, whatever their Status says. ADRs 0019, 0023, 0024,
0026 to 0045, 0047 and 0048 are still proposed.

# ADR 0010: Branches are conditions on steps, not a choice step

**Status:** accepted · 2026-12-28

## Context

The design planned a `choice` step type that names the branch to take. A choice step needs a list of targets that repeats what `depends_on` already says, and every step after it would have to know which branch it is on.

## Decision

- Any step may have a `when`: one value of the run (its input, or the output of a step it depends on), an operator and a constant.
- A step is decided when all its dependencies have **settled**: `COMPLETED` or `SKIPPED`. It runs if at least one of them completed and its own `when` holds. Otherwise it is `SKIPPED`.
- The comparison runs in Postgres, on `jsonb`: numbers are compared exactly, and the value may sit in a stored blob.

## Consequences

- One rule covers if, else, a skipped chain and the join after it.
- A step that depends on a skipped step **and** on a completed one runs. If it belongs to the skipped branch, give it its own `when`.
- An else is a second step with the opposite condition; nothing checks that the two cover every case. If neither holds, both are skipped, and so is a step that depends only on them.
- A step can't tell a skipped dependency's output from a missing one: both are absent from its results.
- There is no `and`, `or` or arithmetic. A step that computes a value and a condition on that value do the same.
- A step with a condition costs one more round trip. Steps without one cost nothing extra.

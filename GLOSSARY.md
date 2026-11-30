# Glossary

Domain terms used in code, docs and reviews. Add a term when a module is named after it.

**Transition**: the only way to change an execution's state. One transaction that locks (execution row, then task row), checks the fencing token when a worker's lease is involved, rejects the change if the execution is no longer RUNNING, applies the change, advances the DAG, commits, and only then wakes idle pollers for newly ready tasks. Lives in `internal/engine/transition.go`; start, complete, fail, sweep and cancel are all transitions, and timers, signals and deadlines will be too.

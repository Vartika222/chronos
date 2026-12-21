# Phase 11 proof: Kubernetes, failover and tenants

**Gate:** a 50,000-workflow surge scales workers up and down, and a live database failover, both pass the invariant checker.

**Result: passed, on a local cluster.** Reports: [surge.json](surge.json), [failover.json](failover.json). The cloud half of the phase (GKE, Cloud SQL, Terraform, the deploy workflow) is not built yet.

Recorded on 2026-12-21 on an Apple M4 laptop: a 3-node kind cluster in Docker Desktop, 2 `chronos-server` pods, Postgres 17 on 3 instances with synchronous replication (CloudNativePG), KEDA, Chaos Mesh. Everything shares one laptop, so the throughput says little about real hardware; the invariants don't depend on it.

## Run it

```bash
deploy/kind/up.sh                  # cluster, images, operators, Helm chart; about 1 GB of downloads
deploy/kind/run.sh surge 50000     # about 10 minutes
deploy/kind/run.sh failover 20000  # about 4 minutes
kind delete cluster --name chronos
```

The runs are phase 10's three workflow shapes, driven from inside the cluster (`cmd/chaos -role cluster`) and checked by the same [invariants.sql](../../chaos/invariants.sql). Keep the laptop awake: closing the lid pauses the cluster and ruins the timings.

## Surge

50,000 runs (260,000 tasks) started at once while Chaos Mesh broke things ([faults.yaml](../../deploy/kind/faults.yaml)).

| | |
| --- | --- |
| Runs | 49,000 completed, 1,000 failed as designed (orders with no seats, all refunded) |
| Faults | 36 worker kills, 4 server kills, 6 slow-network episodes, 2 partitions |
| Invariants | all 0 |
| Worker pods | 1 → 20 in 60 s; back to 1 about 20 s after the last run ended |
| Throughput | 494 tasks/s average, 964 best 30 s |
| Leases that expired, all redelivered | 247 |
| Repeated payment calls absorbed | 853 |

```mermaid
xychart-beta
  title "Worker pods during the surge"
  x-axis "seconds" [0, 30, 60, 90, 120, 150, 180, 210, 240, 270, 300, 330, 360, 390, 420, 450, 480, 510, 540, 570]
  y-axis "pods" 0 --> 20
  line [1, 6, 20, 20, 20, 20, 20, 20, 20, 20, 20, 20, 20, 20, 20, 20, 20, 20, 20, 1]
```

KEDA counts tasks that are ready **or running**. On ready tasks alone it would remove pods that are still working. A removed pod finishes its tasks before it exits.

## Database failover

20,000 runs, with the Postgres primary killed twice, 49 s and 135 s in.

| | First kill | Second kill |
| --- | --- | --- |
| No task completed for | 21.9 s | 21.7 s |

All invariants 0; 184 leases expired and were redelivered. Servers and workers reconnected by themselves. All 3 database instances came back. An earlier run of the same test measured 21.9 s and 23.1 s.

Most of the gap is CloudNativePG noticing the death and promoting a standby. Replication is synchronous ([ADR 0008](../adr/0008-synchronous-replication.md)), so no confirmed work was lost.

## Problems found on the way

| Problem | Fix |
| --- | --- |
| SIGTERM cancelled the running handler and used up an attempt, so every scale-down failed the work in progress | `Worker.Drain`: stop polling, finish, report |
| A poll cut off mid-claim left its task stuck for the 30 s lease | The last poll gets a second to finish, and its task runs |
| A background loop could hang for about 15 minutes on a database host that vanished | Each pass has a 30 s limit |
| The operator's idempotency key `acme/k` matched tenant `acme`'s key `k` | Names with a `/` are always stored with their namespace |
| The killed primary never rejoined: the WAL it needed was gone, leaving one standby | `wal_keep_size: 3GB`; the test now fails unless all 3 instances return |
| Deleting a pod, even with no grace period, let workers finish their short tasks: 35 kills expired only 22 leases | Faults now SIGKILL the process |

## Not covered

- Losing a whole node, or the network to the database.
- The 5 ms to 50 ms tasks finish quickly, so scale-down of long tasks is covered only by the SDK's tests.
- The [release workflow](../../.github/workflows/release.yml) (signed image, SBOM) has never run: it needs a version tag on GitHub.
- KEDA reads the queue depth with the application's own database user. Give it a read-only one in production.

# Chronos

A small durable-execution engine on one Postgres database. Define a workflow as a graph of steps; workers on any machine run them. Servers and workers can die at any moment and the workflow still finishes, with each payment made once.

[Open the console demo](https://vartika222.github.io/chronos/demo/){ .md-button .md-button--primary }
[Download](https://github.com/Vartika222/chronos/releases/latest){ .md-button }
[Source](https://github.com/Vartika222/chronos){ .md-button }

In the demo you can start an order, kill a worker while it runs and watch another one finish it. You can also run a refund that takes one branch or the other, and start a schedule. There is no server behind it: your run is a simulation in your browser that follows the engine's rules, with a 6-second lease instead of 30. The runs already listed are recordings of the real engine, including ones that failed.

## Results

100,000 runs (520,000 tasks) while processes were killed and the network was slowed and cut, on one laptop. [Full report](phase10/README.md).

| Measure | Result |
| --- | --- |
| Lost runs | 0 |
| Duplicate charges | 0 |
| Faults | 103 worker kills, 17 paused workers, 8 server kills, 9 bad-network episodes, 3 partitions |
| Throughput | 834 tasks/s without faults, 509 with them |
| Work resumes after a server is killed | p95 0.6 s |
| Work stops when the Postgres primary is killed ([3-node cluster](phase11/README.md)) | 22 s, nothing lost |

## What happens when something fails

| Failure | What Chronos does |
| --- | --- |
| A worker dies mid-step | Its 30-second lease expires and another worker runs the step, with the same idempotency key |
| A paused worker wakes up and reports late | Its fencing token is out of date, so the report is refused |
| A server dies | The others carry on; all state is in Postgres |
| A step keeps failing | It is retried with backoff, then the steps already done are undone, newest first |
| An AI agent dies mid-run | Its saved model calls are replayed, so finished calls aren't paid for twice |
| Postgres goes down | Work stops until it is back. With synchronous replication, no confirmed work is lost |

Steps run **at least once**. A side effect stays single only if the service it calls honours the idempotency key.

## Run it

Download the archive for your machine and unpack it. With Docker running:

```bash
docker run -d --name chronos-db -p 5432:5432 -e POSTGRES_USER=chronos -e POSTGRES_PASSWORD=chronos postgres:17
```

```bash
DATABASE_URL='postgres://chronos:chronos@localhost:5432/chronos?sslmode=disable' ./chronos-server
```

The programs aren't signed with an Apple certificate, so a Mac blocks them if a browser downloaded them. Clear that in the unpacked folder with `xattr -d com.apple.quarantine chronos-*`.

Then open [localhost:8080/ui](http://localhost:8080/ui/). The [README](https://github.com/Vartika222/chronos#readme) covers writing workflows, the Go and Python SDKs, and the MCP server.

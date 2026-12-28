# Run it on several machines

[`chaos/machines.sh`](../chaos/machines.sh) runs the chaos workload across real machines. Yours hosts Postgres, two servers and one worker. Any laptop on the same Wi-Fi joins as another worker, with nothing to install: Mac, Linux or Windows.

On the first laptop:

```bash
docker compose -f deploy/docker-compose.yml up -d postgres
```

```bash
chaos/machines.sh
```

It prints one short command to type on the other laptop, waits for it to join, and then starts 30,000 runs. While they run, turn off the second laptop's Wi-Fi for a minute, or close its lid. When every run has ended it checks the [invariants](../chaos/invariants.sql) and shows how many steps each machine did and how many were taken over.

No second laptop? Linux containers can stand in for machines. Each has its own network, and one loses it for 45 seconds:

```bash
SIM=2 chaos/machines.sh
```

## Two laptops

On 2026-12-28, two MacBook Airs on home Wi-Fi: 30,000 runs (156,000 steps) in 3 minutes, 863 steps a second, every invariant 0. The second laptop's Wi-Fi was turned off mid-run and it took no work for 39 seconds. The 26 steps it held were run again once their leases expired, and it went back to work when it reconnected.

| Machine | Steps done | Lost their lease, then redone |
| --- | --- | --- |
| Laptop 1 (also Postgres and both servers) | 115,448 | 0 |
| Laptop 2, Wi-Fi off mid-run | 40,552 | 26 |

## Containers as machines

On 2026-12-26, one laptop, with two containers and a second worker joined over the network address as the other machines: 20,000 runs (104,000 tasks) in 6.5 minutes on a busy machine, every invariant 0.

| Machine | Steps done | Taken over by others |
| --- | --- | --- |
| Host | 46,288 | 0 |
| Joined with the printed command | 21,357 | 0 |
| Container 2 | 19,840 | 0 |
| Container 1, offline for 45 s | 16,515 | 16 |

## If it doesn't connect

Use a network you trust. The join command, with an API key made for that run, is served to everyone on it. If a laptop can't connect, check that the first one's firewall lets it in (ports 18080, 18099 and 8383); some guest networks block laptops from reaching each other.

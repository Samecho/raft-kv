# raft-kv

A three-node key-value store with a durable Raft log. Each operation, including a read, waits for a quorum and is then applied in log order. Two connected nodes can keep serving requests after a leader goes down.

| Five local runs | Result |
| --- | ---: |
| Acknowledged writes checked after a full restart | 60 / 60 recovered |
| Writes acknowledged by an isolated leader | 0 / 5 |
| Committed writes recovered after the leader exited before replying | 5 / 5 |
| Histories accepted by Porcupine | 5 / 5 (635 operations) |
| Median time to first successful write after a leader kill | 318 ms |
| Median writes/s, single node → three nodes | 894 → 774 |
| Median write p99, single node → three nodes | 11.5 → 13.6 ms |

![Write throughput, p99 latency and time to the first acknowledged write after a failure](results/raft-kv.png)

## Reproduce

~~~sh
docker compose run --build --rm lab
~~~

The lab runs on Linux and writes a JSON report plus the client histories and Porcupine timelines under `out/`. Each run kills a leader during a seeded concurrent workload, isolates a leader from both peers, and exits a process after a specific put commits but before the gRPC handler can reply. It restarts all three nodes from their existing WALs. Use `docker compose run --rm lab -out=/out -seed=42 -rounds=1 -faults-only` to repeat the first workload and fault sequence. Election deadlines and the ordering of concurrent requests can vary.

The throughput test sends 2,000 puts of 128 bytes over gRPC with eight clients, after 32 warm-up puts. The three nodes run as separate processes inside one Docker Desktop Linux container on an i7-14700F. The chart shows all five runs and their medians. The single-node p99 reached 122 ms in one run. The lab does not measure why that run was slower. See the [raw measurements](results/run.json).

Start the three-container cluster if you want to try the API directly. The Go client talks to loopback ports.

~~~sh
docker compose up --build -d
go run ./cmd/kv put topic raft
go run ./cmd/kv get topic
go run ./cmd/kv delete topic
~~~

## Log and recovery

A read costs another log entry and disk sync. That keeps it on the same path as a write, so an old leader on its own can't reply with stale data. The leader only advances its commit index based on a quorum's durable copies of an entry from its current term. It appends a no-op when it wins an election, which lets it commit and apply the preceding entries recovered from disk.

A node also syncs its term and vote before it grants a vote. WAL frames have a length and checksum. Restart drops an incomplete final frame and rejects a complete frame with a bad checksum. The log grows for the lifetime of the cluster. The transport assumes a trusted local network.

The correctness check models each key as a map cell independent of the server. If a request loses its reply, the checker allows the write to take effect later or have no effect. The fault checks separately verify that the selected put with a missing reply had actually committed and that writes acknowledged before the fault survive the restart.

Built with Go 1.25, gRPC and Protocol Buffers. The replication rules follow the [Raft paper](https://raft.github.io/raft.pdf). The lab uses [Porcupine](https://github.com/anishathalye/porcupine) to check histories.

# raft-kv

A key-value store that keeps serving reads and writes if one of its three nodes goes down. A reply waits for the operation to reach a quorum and be applied. Reads go through the log as well, so an old leader on its own can't return stale data.

## Run three nodes

Start the cluster with Docker Compose.

~~~sh
docker compose up --build -d
go run ./cmd/kv put topic raft
go run ./cmd/kv get topic
go run ./cmd/kv delete topic
~~~

Each node uses its own WAL volume. The Compose ports bind to loopback. The gRPC protocol assumes a trusted local network.

## Log and recovery

Each node syncs the WAL before acknowledging a log append or granting a vote. Frames have a length and checksum. On restart, the node drops an incomplete final frame and fails startup if a complete frame has a bad checksum.

A newly elected leader appends a no-op in its own term. Once that entry commits, it can apply the earlier entries recovered from disk. The log grows for the lifetime of the cluster.

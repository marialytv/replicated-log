# Replicated Log — Iteration 2

The Master appends each client write to its local in-memory log, then sends it to all Secondaries in parallel. Each Secondary exposes the contiguous prefix of the Master's sequence. Its log can temporarily lag behind the Master's.

| Write concern | Client completes after |
| --- | --- |
| `1` | Master appends the write |
| `2` | Master and one Secondary acknowledge the write |
| `W` | Master and `W - 1` Secondaries acknowledge the write |

The supported range is `1` through the number of configured nodes, including Master. Clients that omit the write concern or send `0` retain the Iteration 1 behavior of waiting for all ACKs. A failed replica call does not count towards `W`. The client receives `Unavailable` when the remaining replicas cannot supply enough successful ACKs. A write that has already been appended remains visible on Master, and other replica calls can continue.

## Integration tests

From the repository root with the .NET 10 SDK:

```sh
dotnet test ReplicatedLog.sln --logger 'console;verbosity=normal'
```

The tests cover write concern with two or three Secondaries, replica failures, and the original delay changes. The test transport can hold requests and ACKs, fail a link, and reverse a batch. The reordering test observes `m2` reaching a Secondary before `m1`, then checks that the Secondary publishes `[m1, m2]`. The concurrency test sends 256 writes from eight clients and compares the logs across all nodes.

## Docker Compose

Start a fresh cluster and run the write concern and reordering scenarios from the console client.

```sh
docker compose config --quiet
docker compose build
docker compose up -d --force-recreate --wait master-service secondary1-service secondary2-service
docker compose run --rm grpc-client
docker compose logs master-service secondary1-service secondary2-service
docker compose down
```

The client sends `msg1` with write concern 1, `msg2` with 2, `msg3` with 3, and `msg4` with 1 while the previous write can still be waiting for replication. It reads all three logs before and after the Secondaries catch up.

To change replication timing, edit `ServiceConfig.DelayInSec` or `ServiceConfig.IsReorderingEnabled` in the bind-mounted Secondary configuration and allow the configuration watcher to reload it. The reordering scenario sends five more writes and reads the logs again. The Secondary logs include the sequence number for each acknowledged write.

![Secondary1 With Reordering](Screenshots/Secondary1ReorderingEnabled.png)
![Secondary2 Without Reordering](Screenshots/Secondary2ReorderingDisabled.png)

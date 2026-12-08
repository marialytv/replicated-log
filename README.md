# Replicated Log — Iteration 2

The Master appends each client write to its local in-memory log, then sends it to all Secondaries in parallel. Each Secondary exposes the contiguous prefix of the Master's sequence. Its log can temporarily lag behind the Master's.

| Write concern | Client completes after |
| --- | --- |
| `1` | Master appends the write |
| `2` | Master and one Secondary acknowledge the write |
| `3` | All configured Secondaries acknowledge the write |

Clients that omit the write concern retain the Iteration 1 behavior of waiting for all ACKs.

## Integration tests

From the repository root with the .NET 10 SDK:

```sh
dotnet test ReplicatedLog.sln --logger 'console;verbosity=normal'
```

The tests start one Master and two Secondaries for each case. They set a 5 s delay on S1 for `m1`, add a 6 s delay on S2 for `m2`, then reset both to zero for `m3` and verify the exact log on all three nodes. Separate cases pause both replication requests, verify that the Master already shows the write, then release the requests and forward the ACKs one at a time in both orders. The concurrency test sends 256 writes from eight clients and checks every node for missing or duplicate entries.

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

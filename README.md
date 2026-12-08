# Replicated Log — Iteration 1

The Master appends each client write to its local in-memory log, then sends it to all Secondaries in parallel. Each Secondary appends before returning its ACK. The write succeeds after all ACKs arrive. Reads return the local log, so a write can be visible on the Master while the client is still waiting.

## Integration tests

From the repository root with the .NET 10 SDK:

```sh
dotnet test ReplicatedLog.sln --logger 'console;verbosity=normal'
```

The tests start one Master and two Secondaries for each case. They set a 5 s delay on S1 for `m1`, add a 6 s delay on S2 for `m2`, then reset both to zero for `m3` and verify the exact log on all three nodes. Separate cases pause both replication requests, verify that the Master already shows the write, then release the requests and forward the ACKs one at a time in both orders. The concurrency test sends 256 writes from eight clients and checks every node for missing or duplicate entries.

## Docker Compose

Start a fresh cluster and send three messages:

```sh
docker compose config --quiet
docker compose build
docker compose up -d --force-recreate --wait master-service secondary1-service secondary2-service
docker compose ps
printf 'm1\nm2\nm3\nexit\n' | docker compose run --rm -T grpc-client
docker compose logs master-service secondary1-service secondary2-service
docker compose down
```

The last write should show `m1, m2, m3` on all three nodes. Each write takes about five seconds with the default Secondary delays of five and three seconds. To run the client interactively, use `docker compose run --rm grpc-client` and enter `exit` when done.

To reproduce the delay sequence manually, start a fresh cluster and run the client interactively. Save the bind-mounted JSON files in place and allow a few seconds for the configuration watcher after each edit. Leave the cluster running throughout the sequence.

| Write | `DelayInSec` in `appsettings.Secondary1.json` | `DelayInSec` in `appsettings.Secondary2.json` | Expected client wait |
| --- | ---: | ---: | --- |
| `m1` | 5 | 0 | About 5 s |
| `m2` | 5 | 6 | About 6 s |
| `m3` | 0 | 0 | No artificial delay |

After `m3`, the client should show the exact list `m1, m2, m3` on Master, S1 and S2. Restore the original values of 5 s and 3 s after the check.

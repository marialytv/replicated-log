# Replicated Log — Iteration 3

The Master appends each client write to its local in-memory log and starts delivery to every configured Secondary. Write concern `W` includes the Master's local write, so the client waits for `W - 1` successful replica ACKs. Omitting `W` or setting `W=0` waits for all configured nodes.

A delivery retries after its RPC fails or reaches `ServiceConfig.TimeoutInSec`. Retries use `ServiceConfig.RetryIntervalInSec`. Each message and Secondary has one active delivery, independently of other deliveries and client requests. A client can specify a gRPC deadline to limit its own wait. The Master continues delivery after that deadline.

A Secondary acknowledges messages received into its in-memory log or reorder buffer. Reads expose the contiguous prefix. Repeating an accepted sequence with the same message leaves one entry, and reusing a sequence for a different message returns an error. When a heartbeat detects a new Secondary instance at a configured address, the Master can replay its current in-memory log to that instance.

## Tests

From the repository root with the .NET 10 SDK:

```sh
dotnet test ReplicatedLog.sln --logger 'console;verbosity=normal'
```

The Iteration 3 harness covers recovery after drops, retry after ACK timeout with deduplication, a missing sequence followed by an out-of-order arrival, and a late Secondary while one client waits with `W=3` and another completes with `W=1`. The latter scenario also verifies that a pending delivery to one Secondary does not stop retries to another.

## Docker Compose

```sh
docker compose config --quiet
docker compose build
docker compose up -d --wait master-service secondary1-service secondary2-service
docker compose run --rm grpc-client
docker compose logs master-service secondary1-service secondary2-service
docker compose down
```

For the late-Secondary scenario, start Master and Secondary1, start the console client, then bring up Secondary2. The demo reads each reachable log and reports unavailable Secondaries while they are down.

Master exposes `GET /health` on its HTTP/2 endpoint. The JSON maps configured replica addresses to `Healthy`, `Suspected` after one failed heartbeat, or `Unhealthy` after two consecutive failures. A successful heartbeat restores `Healthy`.

```sh
curl --http2-prior-knowledge http://localhost:5003/health
```

The Secondary settings files support `ServiceConfig.IsAvailable`, `ServiceConfig.DelayInSec`, and `ServiceConfig.IsReorderingEnabled` for simulating availability, server-side delay, and random reordering. Save bind-mounted files in place to let the configuration reload.

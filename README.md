# Fleet Tracking: real-time ingestion backend (.NET 10)

Vehicles send GPS pings over HTTP. The backend stores each accepted batch exactly once in PostGIS, keeps live positions in Redis, and pushes them to a map over SignalR. It also answers spatial queries, tracks trips with ETAs, and keeps ingesting when Redis is down.

## Run it

Needs Docker and the .NET 10 SDK. The load tests also need k6 (`winget install GrafanaLabs.k6`).

```bash
docker compose up -d --wait                      # PostGIS on :5442, Redis on :6389
dotnet run --project src/Fleet.Api -c Release    # migrates the database, then listens on :5180
dotnet run --project tools/Fleet.Simulator -c Release -- --vehicles 200 --rate 200 --batch-size 10 --radius-km 3
```

Open **http://localhost:5180** for the live map:

- **Reconnect proof:** press *Disconnect*. The map freezes while the vehicles keep moving. Press *Reconnect*: every marker snaps to its latest position, red lines show how far off each one was, and the page compares itself with the server.
- **Nearby search:** click the map and drag the radius slider.
- **ETA vs. actual arrival:** save the circle as a geofence, click a vehicle and start a trip. The simulator drives that vehicle there.

Tests and load tests, from the repository root:

```bash
dotnet test                                      # starts its own Postgres and Redis containers
k6 run load/ingest.js                            # 500 vehicles, 1 ping/s each, 2 minutes
k6 run -e PROFILE=burst load/ingest.js           # 10-point batches, 500 -> 2,000 -> 500 requests/s
k6 run load/fanout.js                            # ping timestamp -> SignalR client latency
```

## Architecture

```
POST /api/v1/ingest/batches
  validate -> Redis dedup (100 ms timeout + circuit breaker)
    |-> persist channel (bounded; full = 503) -> HistoryFlushService -> binary COPY -> PostGIS
    |                                                                -> arrival detection
    '-> live channel (bounded; drops oldest)  -> LiveFanoutService -> Redis hot state
                                                                   -> LiveBroadcastService (500 ms tick)
                                                                   -> SignalR + Redis backplane -> clients
```

| Ingest response | Meaning |
|---|---|
| 202 | Accepted and buffered |
| 200 `duplicate` | This batch is already stored |
| 409 + `Retry-After` | Accepted earlier, not committed yet |
| 400 | Invalid. The whole batch is rejected |
| 503 + `Retry-After` | The persist buffer is full. Retry the same `batchId` |

| Endpoint | What it does |
|---|---|
| `GET /api/v1/vehicles/nearby` | Vehicles in a radius right now (Redis GEO) |
| `GET /api/v1/history/nearby` | Vehicles near a point in a time window (PostGIS `ST_DWithin`) |
| `/api/v1/geofences`, `/{id}`, `/{id}/history` | Polygon geofences and who was inside (PostGIS `ST_Contains`) |
| `/api/v1/trips`, `/{id}`, `/{id}/eta`, `/{id}/cancel` | Trips, cached ETAs, actual vs. first estimated arrival |
| `/hubs/fleet` | SignalR hub: `SubscribeVehicles`, `SubscribeAll` |
| `GET /api/v1/stats` | Last-minute summary: buffer depth, flush time by phase, broadcast lag, drops, circuit state |
| `GET /metrics` | The same signals as Prometheus series, plus HTTP and runtime metrics |

There is no authentication: this is a demo backend. Don't expose it, `/metrics` included, to the internet.

## Design decisions and trade-offs

- **Exactly-once history.** COPY has no `ON CONFLICT`, so one transaction first claims batch ids in `ingest_batches` and then copies only the rows of newly claimed batches. Redis dedup is just a fast path.
- **Crash window.** A batch answered with 202 is buffered in memory, not yet durable. If the process crashes, a client retry is accepted again after 30 s, but a client that doesn't retry loses the batch. Closing that window needs a durable log such as Kafka.
- **Two channels.** A slow database can't freeze the map, and a slow live path can't lose history. Live data may be dropped; history pushes back with 503 instead.
- **Redis outages.** Three failures in a row open the circuit for 5 s, and requests then skip Redis. The 100 ms timeout can also open it when the machine is overloaded but Redis is healthy. That is harmless, because Postgres still removes duplicates. The live map does stop updating while Redis is down.
- **Reconnect.** A client joins its group first and then gets a snapshot, so nothing falls in between. Clients keep the newest `recordedAt` per vehicle.
- **Broadcast tick.** Each group gets at most one message per 500 ms per API instance. This protects the backplane and adds up to 500 ms of latency. Every moving vehicle is published even if nobody watches it, which would need changing for very large fleets.
- **Partitions and retention.** Daily partitions, dropped whole after 30 days. Batch ids are kept 7 days. Retention must exceed the accepted timestamp window (72 h) by a day, or a replay could be stored twice; the app refuses to start otherwise.
- **ETA.** Straight-line distance over the 10-minute average speed, with a 5 km/h floor. Without a road network it is optimistic in cities.

## Benchmarks

Measured on 22 December 2026. Raw k6 output is in [`load/results`](load/results).

**Machine:** Intel Core i5-11320H laptop (4 cores, 8 threads), 8 GB RAM, Intel 512 GB NVMe SSD, Windows 11, Balanced power plan. Postgres 17 / PostGIS 3.5 and Redis 7.4 ran in Docker Desktop (3.7 GB for all containers), and the API (.NET 10, Release) and k6 2.4.0 on Windows. Everything shared the same 4 cores, along with an unrelated idle container stack.

### Sustained and fan-out

| Test | p50 | p95 | p99 | Max | Errors |
|---|---|---|---|---|---|
| Ingest: 500 requests/s, one ping each, 2 min (59,999 requests) | 0.60 ms | 2.43 ms | 11.29 ms | 204.73 ms | 0 |
| Ingest at the same rate, Redis frozen for 20 of 45 s (22,500 requests) | 0.51 ms | 2.22 ms | 7.90 ms | 134.61 ms | 0 |
| Fan-out, 50 clients watching 20 vehicles each | 257 ms | 479 ms | 499 ms | 523 ms | 0 |
| Fan-out, 10 clients watching the whole fleet | 277 ms | 503 ms | 542 ms | 582 ms | 0 |

Ingest latency is the time until the 202, so it covers validation, dedup and buffering, not the database write. Fan-out is measured from the ping's own timestamp to receipt in the client, at 500 pings/s, for 60 s. Most of it is waiting for the 500 ms broadcast tick.

### Burst: up to 2,000 requests/s with 10 points each (20,000 points/s)

This is past what the laptop handles reliably. The same test ran six times, in this order:

| Run | GiST index | Rejected with 503 | Ingest p95 | Slowest DB flush |
|---|---|---|---|---|
| 1 | yes | 3.4% | 97 ms | 2.1 s |
| 2 | no | 23.9% | 168 ms | 1.5 s |
| 3 | yes | 49.8% | 139 ms | 6.4 s |
| 4 | no | 0.4% | 40 ms | 0.6 s |
| 5 | no | 0% | 18 ms | 0.5 s |
| 6 | yes | 49.5% | 154 ms | 6.9 s |

- **No accepted point was lost in any run.** Overload shows up as 503s, which clients retry.
- **GiST roughly doubles the write-ahead log:** about 470 bytes per point with it and 215 without (runs 1 and 2).
- **GiST probably causes the write spikes, but this doesn't prove it.** The worst runs had the index, yet run 2 was poor without it. In runs 3 and 6 the SSD's average write latency climbed to around 100 ms, and what triggered that wasn't isolated.
- k6 couldn't start 0.4% to 4.5% of the planned requests in these runs, so the real load was slightly below target.

### Docker Desktop makes COPY look slow

At 500 pings/s, the median COPY took about 46 ms from Windows and 3 ms with the API inside the Docker network. The difference comes from Docker Desktop's port forwarding, so flush times above are pessimistic compared with a Linux host.

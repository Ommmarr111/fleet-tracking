# Fleet Tracking — Real-Time Ingestion Backend (.NET 10)

A write-heavy, real-time fleet tracking backend built with **.NET 10**, **PostgreSQL/PostGIS**, **Redis**, and **SignalR**. Vehicles stream GPS batches over HTTP; the system persists every accepted batch exactly once into time-partitioned PostGIS tables, maintains hot vehicle positions in Redis, fans out throttled live updates over WebSockets, tracks trip ETAs against actual arrivals, and stays online even when Redis goes down.

> **Highlights (measured on a 4-core laptop running API, DBs, and k6 together):**
> - **2.43 ms p95 ingest latency** at 500 pings/sec sustained for 2 minutes (0 errors).
> - **2.22 ms p95 ingest latency** with **0 lost points** during a 20-second Redis freeze via fail-fast circuit breaking.
> - **479 ms p95 end-to-end SignalR fan-out** across 50 subscribers on a 500 ms coalescing tick (~5–10 ms processing overhead).
> - **57 integration tests** running against real PostGIS and Redis containers.

<!-- Optional: record a 10-second GIF of the live map Disconnect/Reconnect recovery and drop it here -->
<!-- ![Live Map Reconnect Demo](docs/demo.gif) -->

---

## Tech Stack

- **Runtime:** .NET 10 (ASP.NET Core Web API), `System.Threading.Channels`, `BackgroundService`
- **Cold Storage & Geospatial:** PostgreSQL 17 + PostGIS 3.5 (daily range partitions, GiST spatial index, Npgsql binary `COPY`)
- **Hot State & Scale-out:** Redis 7.4 (GEO index, Lua hot-state updates, SignalR Redis backplane, ETA cache)
- **Real-Time:** ASP.NET Core SignalR (group subscriptions, 500 ms throttled broadcasts, reconnect snapshot sync)
- **Observability & Verification:** Prometheus `/metrics`, k6 load testing, Leaflet live demo dashboard

---

## Architecture

```mermaid
flowchart LR
    A[POST /api/v1/ingest/batches] --> B[Validate + Redis Dedup<br/>100 ms timeout + Circuit Breaker]
    B -->|Persist Channel<br/>Bounded · 503 when full| C[HistoryFlushService]
    C --> D[Npgsql Binary COPY<br/>PostGIS Daily Partitions]
    C --> E[Arrival Detection]
    B -->|Live Channel<br/>Bounded · DropOldest| F[LiveFanoutService]
    F --> G[Redis Hot State + GEO]
    G --> H[LiveBroadcastService<br/>500 ms coalescing tick]
    H --> I[SignalR + Redis Backplane]
    I --> J[Connected Map Clients]
```

### Ingest Response Semantics

| Status | Meaning |
|---|---|
| `202 Accepted` | Validated, deduplicated, and buffered for flush |
| `200 OK` (`duplicate`) | Batch was already committed |
| `409 Conflict` + `Retry-After` | Batch was accepted earlier and is still in the buffer |
| `400 Bad Request` | Validation failed; the entire batch is rejected |
| `503 Service Unavailable` + `Retry-After` | Persist buffer is full (backpressure); retry with the same `batchId` |

---

## Quick Start

**Prerequisites:** Docker and the .NET 10 SDK. Load tests also require [k6](https://k6.io/) (`winget install GrafanaLabs.k6`).

```bash
docker compose up -d --wait                      # PostGIS on :5442, Redis on :6389
dotnet run --project src/Fleet.Api -c Release    # applies migrations and listens on :5180
dotnet run --project tools/Fleet.Simulator -c Release -- --vehicles 200 --rate 200 --batch-size 10 --radius-km 3
```

### Live Demo (`http://localhost:5180`)

- **Reconnect recovery proof:** Click **Disconnect**—the map freezes while vehicles keep moving on the backend. Click **Reconnect**—every marker snaps immediately to its latest position, red lines draw the drift delta, and the page verifies 0 stale vehicles against the server.
- **Nearby search:** Click anywhere on the map and drag the radius slider (served from Redis GEO).
- **ETA vs. actual arrival:** Save the search circle as a geofence, click a vehicle, and start a trip. The simulator drives that vehicle into the geofence and records actual vs. initial estimated arrival.

### Tests & Load Tests

```bash
dotnet test                                      # runs integration tests with Postgres + Redis containers
k6 run load/ingest.js                            # 500 vehicles, 1 ping/s each, 2 minutes
k6 run -e PROFILE=burst load/ingest.js           # 10-point batches, 500 -> 2,000 -> 500 req/s
k6 run load/fanout.js                            # ping timestamp -> SignalR client receive latency
```

---

## API & Hub Surface

| Endpoint | Purpose |
|---|---|
| `POST /api/v1/ingest/batches` | Batched, idempotent GPS ingestion |
| `GET /api/v1/vehicles/nearby` | Live radius lookup (Redis `GEOSEARCH`) |
| `GET /api/v1/history/nearby` | Historical proximity query in a time window (PostGIS `ST_DWithin`) |
| `/api/v1/geofences`, `/{id}`, `/{id}/history` | Polygon geofences and occupancy history (PostGIS `ST_Contains`) |
| `/api/v1/trips`, `/{id}`, `/{id}/eta`, `/{id}/cancel` | Trip lifecycle, cached ETAs, and estimated vs. actual arrival tracking |
| `/hubs/fleet` | SignalR hub (`SubscribeVehicles`, `SubscribeAll`) with reconnect snapshot sync |
| `GET /api/v1/stats` | Last-minute operational summary (buffer depth, flush phases, broadcast lag, drops, circuit state) |
| `GET /metrics` | Prometheus metrics export (pipeline signals + HTTP and .NET runtime metrics) |

---

## Design Decisions & Trade-Offs

- **Exactly-once history with `COPY`:** PostgreSQL binary `COPY` does not support `ON CONFLICT`. Each flush runs in a single transaction that first claims `batch_id`s in `ingest_batches` (`ON CONFLICT DO NOTHING`) and then copies only newly claimed rows. Redis deduplication acts purely as a fast path.
- **In-memory crash window:** A `202` response means the batch is buffered in memory, not yet flushed to disk. If the process crashes during that window, clients that retry after the 30 s pending window recover the batch; clients that do not retry lose it. Closing this window completely requires a durable log (e.g., Kafka).
- **Decoupled two-channel pipeline:** A slow database cannot freeze the live map, and slow WebSocket consumers cannot block persistence. The live channel uses `DropOldest` under pressure; the persist channel applies backpressure and returns `503`.
- **Redis outage fail-fast:** Redis calls on the ingest path enforce a 100 ms timeout; 3 consecutive failures open the circuit for 5 s so requests bypass Redis immediately. Postgres still enforces idempotency during outages while live map updates pause.
- **Gap-free reconnect:** Clients join their SignalR group *before* requesting the latest state snapshot and retain the highest `recordedAt` timestamp per vehicle, preventing missed or out-of-order frames.
- **Coalesced 500 ms broadcasts:** Each group receives at most one update per 500 ms per API instance. This protects the Redis backplane at the cost of up to 500 ms added latency. Currently all moving vehicles publish on each tick; very large fleets would require active-subscriber filtering.
- **Partitioning & retention guard:** History uses daily partitions dropped whole after 30 days, while `ingest_batches` is retained for 7 days. On startup, the API refuses to boot unless retention exceeds the 72-hour accepted timestamp window by at least 1 day, preventing late replays from bypassing deduplication.
- **Arrival detection on history commit:** Geofence arrivals are evaluated after each Postgres flush rather than on the live channel, because live updates are allowed to drop frames under load.
- **Simple ETA:** Calculated from straight-line distance over a 10-minute rolling average speed (with a 5 km/h floor to prevent division-by-zero when stopped). Without road-network routing, city ETAs are optimistic.

---

## Benchmarks

Measured on **22 December 2026**. Raw k6 outputs are stored in [`load/results`](load/results).

**Test machine:** Intel Core i5-11320H (4 cores / 8 threads), 8 GB RAM, 512 GB Intel NVMe SSD, Windows 11 (Balanced power plan). Postgres 17 / PostGIS 3.5 and Redis 7.4 ran in Docker Desktop (3.7 GB container allocation), while the .NET 10 Release API and k6 2.4.0 ran natively on Windows—all sharing the same 4 cores alongside an unrelated idle container stack.

### Sustained Ingest & SignalR Fan-Out

| Scenario | p50 | p95 | p99 | Max | Errors |
|---|---:|---:|---:|---:|---:|
| Ingest: 500 req/s, 1 ping/req, 2 min (59,999 reqs) | 0.60 ms | 2.43 ms | 11.29 ms | 204.73 ms | 0 |
| Ingest: 500 req/s, Redis frozen 20 s of 45 s (22,500 reqs) | 0.51 ms | 2.22 ms | 7.90 ms | 134.61 ms | 0 |
| Fan-out: 50 clients watching 20 vehicles each (60 s @ 500 pings/s) | 257 ms | 479 ms | 499 ms | 523 ms | 0 |
| Fan-out: 10 clients watching full fleet (60 s @ 500 pings/s) | 277 ms | 503 ms | 542 ms | 582 ms | 0 |

*Notes:* Ingest latency measures time to `202` (validation, dedup, buffering—not async DB flush). Fan-out latency measures ping timestamp to SignalR client receipt; with a 500 ms tick, expected wait time alone is ~250 ms median and ~475 ms p95, leaving only ~5–10 ms of actual delivery overhead.

### Burst Stress: Up to 2,000 req/s × 10 Points (20,000 points/s)

This load exceeds what the 4-core laptop sustains reliably. Six consecutive runs were recorded in order:

| Run | GiST Index | Rejected (`503`) | Ingest p95 | Slowest DB Flush |
|---:|---|---:|---:|---:|
| 1 | Yes | 3.4% | 97 ms | 2.1 s |
| 2 | No | 23.9% | 168 ms | 1.5 s |
| 3 | Yes | 49.8% | 139 ms | 6.4 s |
| 4 | No | 0.4% | 40 ms | 0.6 s |
| 5 | No | 0% | 18 ms | 0.5 s |
| 6 | Yes | 49.5% | 154 ms | 6.9 s |

**Key findings from burst testing:**
- **Zero data loss:** No accepted point was lost in any run; overload surfaced cleanly as retryable `503` responses.
- **GiST WAL overhead:** The spatial index roughly doubled write-ahead log volume (~470 bytes/point with GiST vs. ~215 bytes/point without in runs 1–2).
- **Write spike root cause not fully isolated:** Worst flushes occurred with GiST enabled, though run 2 also degraded without it; SSD average write latency spiked to ~100 ms in runs 3 and 6.
- **Load generator saturation:** k6 dropped 0.4%–4.5% of scheduled iterations during burst peaks, placing actual load slightly below target.
- **Docker Desktop networking penalty:** At 500 pings/s, median `COPY` took ~46 ms from Windows host vs. ~3 ms with the API inside the Docker network due to Docker Desktop port forwarding. Flush latencies on a native Linux host will be significantly lower.

---

## Known Limitations

- **No authentication or authorization:** Built as a focused ingestion and real-time engineering demo—do not expose the API or `/metrics` directly to the public internet.
- **CDN assets on the demo map:** The Leaflet map page loads Leaflet, the SignalR JS client, and map tiles over the internet.
- **Single-node Redis assumption:** Hot-state Lua scripts touch multiple keys without cluster hash tags.

# Distributed Browser-Based Execution — Design

## Overview

A system that allows volunteer users to loan their browser's compute, memory, and storage to a researcher or nonprofit to perform distributed queries over large datasets. Workers run DuckDB WASM client-side; a central backend coordinates work and assembles results.

### Actors

- **Researcher** — uploads a dataset and queries, waits for results
- **Volunteer workers** — opt-in users who open a webpage and contribute browser compute
- **Backend coordinator** — assigns chunks, tracks state, assembles results

### High-Level Flow

```
Researcher submits dataset_url + partition_sql + merge_sql
         │
         ▼
Backend reads Parquet row group metadata from URL (via DuckDB httpfs)
Creates one chunk per row group, enqueues them
         │
         ▼
Volunteer browsers connect → receive chunk assignments via WebSocket
         │
         ▼
Each worker:
  1. Uses DuckDB WASM httpfs to read its assigned row group directly
     from the researcher-provided URL (range requests, no full download)
  2. Runs partition_sql against a "partition_data" view of that row group
  3. Uploads partial result (Parquet) to backend
         │
         ▼
Researcher browser runs merge SQL in DuckDB against all partial results
         │
         ▼
Researcher receives completion notification + download URL via WebSocket
```

---

## Design Decisions

### Query Model

**Embarrassingly parallel map-reduce with broadcast joins.**

- Researcher provides two SQL statements:
  - `partition_sql` — runs in each browser against that worker's data slice
  - `merge_sql` — runs on the server against all assembled partial results
- Small lookup/reference tables can be broadcast to every worker in full alongside their partition
- Concatenation-only jobs (filters) use `SELECT * FROM partial_results` as the merge query

**Out of scope (for now):** shuffle joins. These would require WebRTC peer-to-peer data exchange between browsers, which introduces barrier synchronization, worker churn recovery, TURN relay fallback, and volunteer IP privacy issues. Deferred until the core system is proven.

### Data Format

| Context | Format |
|---|---|
| Researcher dataset | Parquet at a researcher-provided URL (S3, GCS, any HTTP) |
| Partition delivery to workers | DuckDB WASM httpfs reads one row group directly from the URL |
| Worker result upload | Parquet |

No dataset upload to the backend — the researcher provides a URL to an existing Parquet file. The backend reads only the file metadata (row group count) via DuckDB httpfs. Workers fetch their assigned row group directly from the source URL using HTTP range requests, handled internally by DuckDB WASM's httpfs extension.

**CORS requirement:** the data source must serve `Access-Control-Allow-Origin` headers permitting the worker page's origin. Public S3 buckets with CORS configured work out of the box.

### Partition Sizing

**Static: 128MB per partition, aligned to one Parquet row group.**

- Parquet's default row group size is 128MB, so partition boundaries are encoded in the file footer
- Workers pull from a queue as they finish — a small volunteer pool makes progress, just more slowly
- Target partition size is a single server config constant, to be tuned later

### Result Assembly

**Server runs DuckDB to execute the merge query.**

- All partial results are collected by the backend as Parquet files
- Once all partitions are complete, the server runs `merge_sql` against them using a local DuckDB instance
- The server DuckDB instance only ever sees partial results (small aggregates), not the full dataset
- The same DuckDB instance handles Parquet ingest and row group indexing at upload time

### Communication Protocol

**WebSocket throughout** — consistent transport for both researchers and volunteer workers.

**Researcher WebSocket (`/ws/jobs/{job_id}`):**
- Subscribe after job submission to receive live progress
- Events: `partition_complete` (with count/total), `merge_complete` (with download URL), `job_failed`
- Reconnection-safe: re-subscribing to the same job ID replays current state

**Worker WebSocket (`/ws/worker`):**
- Backend pushes chunk assignments immediately when a worker is available
- Worker sends a keepalive ping every **30 seconds** while computing
- **2-minute timeout** (4 missed heartbeats) → chunk re-queued and reassigned

**Chunk state machine:**
```
PENDING → ASSIGNED → IN_PROGRESS → COMPLETE
                  ↘             ↘
                  FAILED         FAILED (timeout)
                     ↓
                  PENDING (re-queued)
```

### Authentication

**Pre-shared key** for now. Sent as a header on all HTTP and WebSocket requests. Both researchers and volunteer workers use the same key.

Known limitations: no per-user revocation, no audit trail, key is visible in browser devtools. Per-volunteer tokens are the natural next step.

---

## Known Limitations / Future Work

- **Shuffle joins** — deferred; would require WebRTC peer-to-peer with significant coordination complexity
- **Dynamic partition sizing** — currently static at 128MB; could adapt based on volunteer pool size and worker performance feedback
- **Authentication** — pre-shared key only
- **Mobile support** — browser memory constraints on mobile may require smaller partition sizes or explicit exclusion

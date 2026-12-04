# Distributed Middleware for AI Inference

A Python/Flask prototype of a distributed middleware layer for simulated AI inference. The system discovers workers, routes model requests, detects failures, shares versioned worker state between middleware nodes, and elects an advisory coordination leader.

The project is a **local distributed-systems simulation**, not a production inference platform. Inference workers simulate processing delay rather than running a real language model. The architecture demonstrates resource discovery and allocation, failure detection, gossip, versioned replication and eventual consistency, advisory leader election, and the cost of durable state storage.

## 1. Overview

A client sends an inference request to any middleware node. That node finds healthy workers advertising the requested model and forwards the request according to the selected routing policy. Workers register with a middleware node, send heartbeats, and can reconnect to another middleware node if necessary.

```text
                      Client
                         |
                  POST /infer
                         |
               +---------v---------+
               |   Middleware 1    |<--------+
               |      :8000        |         |
               +---------+---------+         |
                         |                   |
                peer discovery, gossip,      |
                versioned replication,       |
                advisory leader election     |
                         |                   |
            +------------+------------+      |
            |                         |      |
   +--------v--------+       +--------v-------+-+
   |  Middleware 2   |       |  Middleware 3    |
   |      :8001      |<----->|      :8002       |
   +-----------------+       +------------------+
            |                         |
            +------------+------------+
                         |
            Eligible local / remote workers
                         |
          +--------------+--------------+
          |              |              |
      Worker 1       Worker 2       Worker 3
       :9101          :9102          :9103
```

Each middleware node maintains **its own local worker registry, versioned remote worker records, and peer-health state**. Workers preferentially register with one middleware node, can switch registration targets after failures, and send periodic heartbeats. Middleware nodes exchange worker metadata through gossip, not through a central database.

Remote worker routing is **opt-in**: start middleware with `--distributed-routing` to consider trusted, fresh remote worker records. The registry uses **eventual consistency**, not a strongly consistent shared database.

**Typical request path:** client -> any healthy middleware -> select a compatible eligible local/remote worker -> simulated inference -> response. An advisory leader provides coordination diagnostics, but inference forwarding does not depend on a single leader.

### Component diagram

```mermaid
flowchart LR
    C[Client] -->|POST /infer| M1

    subgraph Cluster[Middleware cluster]
        M1[middleware-1<br/>:8000] <-->|gossip| M2[middleware-2<br/>:8001]
        M2 <-->|gossip| M3[middleware-3<br/>:8002]
        M1 <-->|gossip| M3
    end

    subgraph Node[Inside each middleware node]
        direction TB
        REG[Versioned registry<br/>registry.py, replication.py] --- DB[(SQLite<br/>persistence.py)]
        REG --- RT[Routing policies<br/>routing.py]
        REG --- GS[Gossip<br/>gossip.py, peers.py]
        FD[Failure detector<br/>failure_detector.py] --- REG
        EL[Advisory election<br/>election.py]
    end

    W1[worker-1<br/>:9101] -->|register + heartbeat| M1
    W2[worker-2<br/>:9102] -->|register + heartbeat| M2
    W3[worker-3<br/>:9103] -->|register + heartbeat| M3
```

### Restart-recovery sequence

```mermaid
sequenceDiagram
    participant DB as SQLite (middleware-2.db)
    participant M2 as middleware-2
    participant W as worker-2
    participant P as Peers (middleware-1, middleware-3)

    Note over M2: Process crashes, then restarts
    M2->>DB: Load snapshot (before peers, election, gossip start)
    DB-->>M2: Local workers, remote workers, tombstones, versions
    Note over M2: Local workers = pending (not routable)<br/>Remote workers = unverified (not routable)
    W->>M2: POST /heartbeat
    M2-->>W: 404 (not registered yet)
    W->>M2: POST /register
    M2->>DB: Save record (version continues, never resets)
    Note over M2: worker-2 re-verified and routable again
    P->>M2: POST /gossip (higher version wins, tombstones kept)
    Note over M2: Remote records re-verified
    Note over M2: GET /recovery/status → recovery_complete = true
```

## 2. Implemented Features

| Component                                | Function                                                                                                                                        |
| ---------------------------------------- | ----------------------------------------------------------------------------------------------------------------------------------------------- |
| Worker registration and discovery        | Records worker ID, address, supported models, capacity, and metadata; selects model-compatible workers.                                         |
| Heartbeats and failure detection         | Workers periodically report liveness and active request counts; a timed-out worker becomes unavailable.                                         |
| Load-aware routing                       | Supports `round_robin`, `least_loaded`, `capacity_aware`, `power_of_two`, and `adaptive`.                                                       |
| Distributed inference routing            | Routes to eligible local or replicated remote workers; retries connection-establishment failures when safe.                                     |
| Middleware peer discovery                | Discovers peers and monitors their availability.                                                                                                |
| Gossip                                   | Exchanges worker state with randomly selected peers for eventual dissemination.                                                                 |
| Versioned replication                    | Keeps owner-tagged worker records and tombstones; rejects stale updates to prevent deleted-state resurrection.                                  |
| Leader election                          | Elects the highest-priority healthy middleware node for **advisory** coordination.                                                              |
| SQLite registry persistence and recovery | Persists versioned registry snapshots per middleware node; restores state on restart with worker re-verification and recovery status reporting. |

### Distributed mechanisms

- **Resource discovery:** Workers advertise their available models and scheduling metadata. A middleware node filters registered/replicated records by model and health before choosing a destination.
- **Gossip dissemination:** Middleware periodically exchanges worker state with a randomly selected peer (default interval 2 seconds and fanout 1), so knowledge can propagate over multiple rounds.
- **Versioned replication:** Worker state includes its owning middleware node and a monotonically increasing version. Merge logic rejects stale updates and retains newer deletion tombstones to prevent resurrection.
- **Failure handling:** Worker heartbeat timeouts mark failed workers unavailable, while per-request routing can retry a different worker after safe connection-establishment failures. Peer health drives leader reelection.
- **Advisory leader election:** The highest-priority healthy node (normally `middleware-3` in a three-node cluster) is selected for diagnostics. No quorum or distributed write lock is implied.
- **Persistence and restart recovery:** `PersistentRegistryStore` saves validated SQLite snapshots per middleware node. On restart, local workers remain pending until re-registration, while restored remote workers require fresh gossip before routing.

### Persistence and automatic restart recovery

Each middleware node stores its versioned registry state in a separate SQLite database, including local and remote worker records, deletion tombstones, and local version counters. Persistence is enabled by default; start middleware with `--no-persistence` to use only in-memory registry state. The cluster scripts use `DATA_DIR` (default: `data/`) for each node's database.

After a restart, records restored from disk are **not immediately trusted as live workers**. Local workers remain pending until they re-register, and restored remote workers require fresh gossip before they become eligible for distributed routing. Persistent version counters and tombstones protect against resetting versions or resurrecting stale deletions. If a registry update cannot be written to SQLite, registration and heartbeat requests return HTTP 503 and roll back their in-memory changes instead of acknowledging a failed save.

`GET /recovery/status` reports restored-record counts, pending local workers, unverified remote records, re-verified workers, and recovery status. `recovery_complete` means no unverified records remain; `recovery_timed_out` reports that the grace period expired with unresolved records. A recovery timeout does **not** by itself mean inference is unavailable. Both short-outage recovery and recovery after worker migration are tested in Section 9.

**Limits of the design:** Leader election is not a quorum/consensus protocol and does not guarantee a unique leader under network partitions. Worker capacities are scheduling metadata, not enforced concurrency limits. Routing retries avoid ambiguous failures that could duplicate execution. Remote routing is restricted to known owners and an explicitly allowed address/port range by default.

## 3. Prerequisites and Installation

- Python 3 and `pip`
- Git
- Bash and `curl` for the cluster scripts (Git Bash on Windows, or a Unix-like shell)
- Local ports **8000–8002** (middleware) and **9101–9103** (workers) available

Clone the repository and work from its root:

```bash
git clone https://github.com/jsfmu/distributed_middleware.git
cd distributed_middleware
python -m venv .venv
```

Activate the environment:

```bash
# Windows Git Bash
source .venv/Scripts/activate
```

```bash
# Linux/macOS instead:
source .venv/bin/activate
```

Install dependencies:

```bash
python -m pip install -r requirements.txt
```

The commands below use `PYTHON=python` because some Git Bash environments resolve `python3` differently from the active virtual environment.

On Windows PowerShell, activate with `.venv\Scripts\Activate.ps1`; on Linux/macOS, use `source .venv/bin/activate`. The cluster scripts use Bash; the command examples below are written for **Windows Git Bash**, with `python` available on `PATH`.

## 4. Quick Start: Three Middleware Nodes and Three Workers

### Step 1 — Start middleware nodes

In the repository root, run:

```bash
MIDDLEWARE_ARGS="--distributed-routing --routing-policy adaptive" PYTHON=python bash scripts/start_middleware_nodes.sh 3
```

This starts `middleware-1`, `middleware-2`, and `middleware-3` on ports `8000`, `8001`, and `8002`. The script generates `run/peers.json` and writes process logs to `logs/`.

To test a fixed routing policy, replace `adaptive` with one of the four other policies. To restrict routing to each middleware's local workers, omit `--distributed-routing`. The environment variable `MIDDLEWARE_ARGS` passes extra command-line flags to each started middleware process.

### Step 2 — Start workers

```bash
PYTHON=python bash scripts/start_workers.sh 3 3
```

This starts `worker-1`, `worker-2`, and `worker-3` on ports `9101`, `9102`, and `9103`, with the model name `llama`. Each worker is given a preferred middleware node and the other nodes as fallback registration destinations. The script configures a 2-second worker heartbeat interval.

### Step 3 — Check cluster health

```bash
curl http://127.0.0.1:8000/health
curl http://127.0.0.1:8001/health
curl http://127.0.0.1:8002/health

curl http://127.0.0.1:8000/workers
curl http://127.0.0.1:8000/peers
curl http://127.0.0.1:8000/replication/workers
curl http://127.0.0.1:8000/recovery/status
curl http://127.0.0.1:8000/election/status
```

Peer discovery and gossip are asynchronous; allow several seconds for nodes to observe each other. `GET /workers` shows directly registered workers, while `GET /replication/workers` also exposes replicated state.

With all three middleware nodes healthy, `middleware-3` should eventually be the advisory leader. This is an observation of each node's local election status, not a consensus proof.

To see request-routing metadata, use `curl -i` when sending an inference request. Successful responses include `X-Routing-Policy`, `X-Routing-Reason`, `X-Worker-Owner`, `X-Worker-Scope`, and `X-Routing-Attempts`. The last header is useful for verifying whether a safe retry occurred.

### Step 4 — Send an inference request

Using the included client:

```bash
python src/client.py --middleware-port 8000 --model llama --input "Hello from the client"
```

Or directly through HTTP:

```bash
curl -X POST http://127.0.0.1:8000/infer \
  -H 'Content-Type: application/json' \
  -d '{"model":"llama","input":"test request"}'
```

A successful response identifies the selected worker and contains a **simulated** inference result. To inspect routing candidates:

```bash
curl "http://127.0.0.1:8000/routing/candidates?model=llama"
```

### Step 5 — Stop the cluster

```bash
PYTHON=python bash scripts/stop_all.sh
```

The script uses PID files in `run/`. On Windows/Git Bash, shell PIDs may not match native Windows Python PIDs; therefore **verify that ports are free before restarting**. If a port is still occupied, inspect the owning process and its command line before terminating it. Do not assume removing a PID file stops a running process.

## 5. Single-Node Manual Setup (Optional)

Instead of the cluster scripts, use separate terminals from the repository root:

```bash
# Terminal 1: middleware
python src/middleware/middleware.py --port 8000 --node-id middleware-1 --routing-policy adaptive
```

```bash
# Terminal 2: worker
python src/worker/worker.py --id worker-1 --port 9101 --models llama \
  --middleware 127.0.0.1:8000 --heartbeat-interval 2
```

```bash
# Terminal 3: client
python src/client.py --middleware-port 8000 --model llama --input "Single-node test"
```

For worker-side simulation, the worker accepts `--capacity`, `--delay`, `--jitter`, `--load-penalty`, `--heartbeat-interval`, and `--gpu`. It also supports comma-separated model names (`--models llama,vision`) and a fallback middleware list (`--middleware 127.0.0.1:8000,127.0.0.1:8001`).

Example heterogeneous worker (run in a separate terminal with unused port `9104`):

```bash
python src/worker/worker.py --id worker-4 --port 9104 --models llama \
  --middleware 127.0.0.1:8000,127.0.0.1:8001 \
  --capacity 8 --delay 0.4 --jitter 0.05 --load-penalty 0.3 \
  --heartbeat-interval 2
```

The `--capacity` value is **advertised metadata** used by routing; it does not strictly reject requests above the number of advertised slots. For a worker without middleware registration, use `--standalone`.

## 6. Routing Strategies

| Policy           | Selection method                                             | Main tradeoff                                                                 |
| ---------------- | ------------------------------------------------------------ | ----------------------------------------------------------------------------- |
| `round_robin`    | Rotates through compatible workers.                          | Simple, but ignores unequal load and speed.                                   |
| `least_loaded`   | Chooses the fewest active requests.                          | Reacts to load, but ignores capacity differences.                             |
| `capacity_aware` | Minimizes `active_requests / capacity`.                      | Handles heterogeneous advertised capacities, but depends on accurate metrics. |
| `power_of_two`   | Samples two workers, then chooses the less-loaded candidate. | Avoids scanning every candidate, but introduces randomness.                   |
| `adaptive`       | Chooses one of the above based on current worker conditions. | Can adjust to conditions, but its benefit depends on the workload.            |

### Routing implementation details

- **Round robin:** Thread-safe per-model rotation over compatible workers; does not inspect load.
- **Least loaded:** Select the lowest reported `active_requests` value; deterministic worker-ID tie-break.
- **Capacity aware:** Compute `utilization = active_requests / capacity` and choose the minimum. Workers with invalid capacities are not selected when valid alternatives exist; if _none_ have valid capacity, the selector falls back to round robin.
- **Power of two:** Randomly sample two compatible workers and select the one with lower reported load; resolve equal loads randomly.
- **Adaptive:** Select a policy _before_ each request based on current observed conditions, rather than combining numerical scores from several policies.

Adaptive conditions are evaluated in this order:

| Condition                                                  | Selected policy  | Reason                        |
| ---------------------------------------------------------- | ---------------- | ----------------------------- |
| Only one compatible worker                                 | `round_robin`    | `single_worker`               |
| Any missing/invalid load metric                            | `round_robin`    | `missing_load_information`    |
| All workers have zero active requests                      | `round_robin`    | `all_workers_idle`            |
| All capacities are valid, differ, and there is active load | `capacity_aware` | `different_worker_capacities` |
| Maximum load minus minimum load is at least 2              | `least_loaded`   | `load_imbalance`              |
| At least four candidates remain                            | `power_of_two`   | `large_worker_pool`           |
| Otherwise                                                  | `round_robin`    | `similar_worker_loads`        |

Because the rules are ordered, the capacity-aware branch can take priority over load imbalance in a heterogeneous worker pool. Adaptive routing is **heuristic**, not an online-learning optimizer. Its advantages depend on conditions and should not be generalized from one benchmark workload.

## 7. Monitoring and Diagnostic Endpoints

| Endpoint                              | Purpose                                                                |
| ------------------------------------- | ---------------------------------------------------------------------- |
| `GET /health`                         | Middleware health and leader summary.                                  |
| `GET /workers`                        | Locally registered worker records.                                     |
| `GET /peers`                          | Known middleware peers and last observed status.                       |
| `GET /gossip/received`                | Received gossip snapshots for inspection.                              |
| `GET /gossip/workers`                 | Consolidated gossip view.                                              |
| `GET /replication/workers`            | Versioned local records, remote records, and tombstones.               |
| `GET /recovery/status`                | Restored records, pending verification, completion, and timeout flags. |
| `GET /routing/candidates?model=llama` | Workers eligible for local/remote inference routing.                   |
| `GET /election/status`                | Local advisory election state.                                         |
| `GET /election/coordination`          | Read-only diagnostic on the active leader; nonleaders return an error. |
| `POST /infer`                         | Inference request with `model` and `input`.                            |

Workers expose `GET /health`, `GET /metrics`, and `POST /infer` on their own ports. Middleware also uses `POST /register`, `POST /heartbeat`, and `POST /gossip` internally.

## 8. Tests

Run unit/regression tests from the repository root:

```bash
python -m unittest discover -s tests -p 'test_*.py' -v
```

Run the SQLite registry persistence-specific tests:

```bash
PYTHON=python bash scripts/test_persistent_registry.sh
```

The repository also provides integration scripts for multiple middleware nodes, leader election, and middleware recovery:

```bash
EXPECT_GOSSIP=1 PYTHON=python bash scripts/test_multi_node.sh all
PYTHON=python bash scripts/test_leader_election.sh

# Short outage: worker returns to its original middleware
PYTHON=python bash scripts/test_restart_recovery.sh

# Extended outage: worker fails over before its middleware returns
PYTHON=python bash scripts/test_long_outage_recovery.sh
```

Each restart scenario starts a temporary local cluster, injects a middleware failure, records its metrics in `results/`, and stops its processes. Run only one cluster integration test at a time.

Typical test coverage includes registry validation, stale/duplicate replication updates, tombstones, peer discovery, election announcements, distributed inference routing, SQLite snapshot integrity, registration/heartbeat rollback on storage failure, restart recovery, metrics, and all five scheduling policies. The latest regression run completed **209 tests with 0 failures**, including the new leader-independent recovery test.

The Bash integration tests launch and terminate processes. Run them against a **clean cluster**, and confirm the required ports are available first. The current `common.sh` uses a Python socket connection check for occupied ports, but PID-file-based termination may still fail to stop native Windows listener PIDs. For that environment, prefer direct Python tests and verify the port owners before running destructive integration tests. Do **not** assume `stop_all.sh` succeeded based only on its output.

Additional checks were also completed:

```bash
# Validate the published five-trial restart-recovery CSVs
python scripts/validate_fault_tolerance_results.py

# Check that local recovery can finish without an active advisory leader
python -m unittest discover -s tests -p 'test_recovery_without_leader.py' -v
```

The CSV verifier checks internal consistency and nonnegative event timings; it does not compare every row against archived runtime logs. The leader-independent test simulates unavailable advisory leadership and does not substitute for a multi-node partition test.

### Formal test cases

Results from macOS with Python 3.9. Unit tests run as `python3 -m unittest <module>`; the Bash scripts each start and stop their own local cluster, so run only one at a time.

| ID  | Requirement                 | How to run                                             | Expected result                                                                             | Actual                     |
| --- | --------------------------- | ------------------------------------------------------ | ------------------------------------------------------------------------------------------- | -------------------------- |
| TC1 | Resource discovery          | `tests.test_registry`                                  | Registered workers appear in the registry with status, load, and heartbeat time             | PASS (12 tests)            |
| TC2 | Multi-node discovery        | `EXPECT_GOSSIP=1 bash scripts/test_multi_node.sh all`  | Independent nodes, a joining node, a crashed node, and peer recovery all behave correctly   | PASS (24 checks)           |
| TC3 | Resource allocation         | `tests.test_routing`                                   | Each policy selects the expected worker; unavailable workers are skipped                    | PASS (16 tests)            |
| TC4 | Gossip                      | `tests.test_gossip_replication`                        | A peer learns workers registered on another node                                            | PASS (5 tests)             |
| TC5 | Version conflict            | `tests.test_replication`                               | Higher version wins; a stale version (v6 after v8) and duplicates are rejected              | PASS (28 tests)            |
| TC6 | Leader election             | `bash scripts/test_leader_election.sh`                 | A leader is elected; after it is killed a replacement is elected and inference continues    | PASS (see note)            |
| TC7 | Persistence                 | `tests.test_persistence`                               | Records, versions, and tombstones survive closing and reopening SQLite                      | PASS (18 tests)            |
| TC8 | Middleware restart recovery | `bash scripts/test_restart_recovery.sh`                | State restored, versions not reset, workers re-verified, cluster converges, inference works | PASS (13 checks, 3/3 runs) |
| TC9 | Recovery without a leader   | `tests.test_recovery_without_leader`                   | Local recovery completes with no advisory leader                                            | PASS (1 test)              |
| All | Full regression suite       | `python3 -m unittest discover -s tests -p 'test_*.py'` | All unit and regression tests pass                                                          | PASS (209 tests)           |

**Note on TC6:** the check that the killed leader is already marked `unavailable` runs immediately after the new leader is seen, with no retry. It failed once in three runs because of this timing; the election itself succeeded every time.

### Manual verification scenarios

1. **Successful request:** With a three-node cluster running, send `POST /infer` to middleware-1, verify a worker responds, and inspect `/routing/candidates?model=llama`.
2. **Worker failure:** Terminate a _verified_ worker process, send inference requests through a surviving middleware, and confirm fallback routing; check that the failed worker eventually becomes unavailable (configured heartbeat timeout: 30 seconds).
3. **Leader failure:** Terminate the confirmed process for `middleware-3`, continue sending inference requests to `middleware-1`, and poll `/election/status` on both survivors until they select `middleware-2`.
4. **Replication consistency:** Register a worker and inspect `/replication/workers` on peers. A controlled newer deletion tombstone must supersede a stale live record.

The benchmark scripts below automate several of these scenarios; they intentionally inject failures and should not be used in a cluster that must remain available.

## 9. Performance and Fault-Tolerance Evaluation

Experiments used **simulated inference workers and local loopback networking**; results are representative of the configured local test environment, not wide-area deployment. Percentile estimates from five runs are preliminary, and different benchmark scripts may use different percentile conventions.

### 9.1 Routing policy comparison (earlier experiment)

Three heterogeneous workers were configured with advertised capacities of **8, 4, and 2**, base inference delays of **0.4, 0.5, and 0.7 seconds**, a load penalty of **0.3**, and a heartbeat interval of **0.2 seconds**. Each policy was tested with **60 requests**, **6 concurrent clients**, and **3 trials** (900 requests total); all 900 succeeded.

| Routing policy   | Mean latency (ms) | P95 latency (ms) | Throughput (req/s) |
| ---------------- | ----------------: | ---------------: | -----------------: |
| `round_robin`    |            759.10 |          1143.76 |               7.34 |
| `least_loaded`   |            706.25 |          1125.00 |               7.93 |
| `capacity_aware` |            687.98 |           932.88 |               8.30 |
| `power_of_two`   |            728.69 |          1136.42 |               7.96 |
| **`adaptive`**   |        **683.12** |       **929.67** |           **8.33** |

Compared with round robin, adaptive showed a **10.01% reduction in average latency**, **18.72% reduction in P95 latency**, and **13.53% increase in throughput** under this configuration. However, adaptive chose `capacity_aware` for **162/180 requests (90%)** and `round_robin` for **18/180 (10%)**. Its mean latency was only about **0.71% better than capacity aware**; these results do not establish an independent benefit from frequent switching or superiority across other workloads.

To reproduce the basic benchmark (the middleware must already be started with the _matching_ policy and workers with the model `llama`):

```bash
python tests/benchmark_routing.py --policy adaptive --model llama \
  --scenario heterogeneous --count 60 --concurrency 6 --trial 1
```

If you change `--policy`, restart the middleware with that same routing policy; the benchmark validates `/health` before proceeding. The script saves per-request CSVs and a trial summary to `results/routing/`. The original heterogeneous measurements used individually configured worker delays/capacities and should not be expected from the unmodified quick-start workers.

### 9.1b Scalability with workers and clients (five-trial evaluation)

A single middleware node was run with **3, 6, and 12 homogeneous simulated workers** (0.5 s inference delay) and **1, 6, 12, and 24 concurrent clients**, for each of `round_robin`, `least_loaded`, and `capacity_aware`. Each configuration used **5 trials with 300 measured requests per trial**. Persistence was disabled to isolate routing from durable registry updates.

The updated benchmark runner supports configurable worker counts, client concurrency, routing policies, trials, requests, and warm-up requests. It verifies worker readiness, runs warm-up requests separately from measured requests, validates per-request CSVs, handles cleanup, and stores runs in separate timestamped directories. The plotting script includes trial-level variability, throughput, latency, failure rates, and worker load distribution. The underlying inference request-generation logic remains unchanged.

| Experiment parameter        | Configuration                             |
| --------------------------- | ----------------------------------------- |
| Middleware nodes            | 1                                         |
| Worker counts               | 3, 6, 12                                  |
| Concurrent clients          | 1, 6, 12, 24                              |
| Policies                    | Round Robin, Least Loaded, Capacity Aware |
| Trials per configuration    | 5                                         |
| Measured requests per trial | 300                                       |
| Unique configurations       | 36                                        |
| Completed trials            | 180                                       |
| Successful requests         | **54,000/54,000**                         |
| Failed requests             | **0**                                     |

Six-worker results (arithmetic means of five trial-level metrics, including trial-level P95 and P99 rather than pooled percentiles):

| Policy           | Workers | Clients | Throughput (req/s) | Mean latency (ms) | P95 (ms) | P99 (ms) |
| ---------------- | ------: | ------: | -----------------: | ----------------: | -------: | -------: |
| `round_robin`    |       6 |       1 |               1.96 |            510.40 |   528.16 |   536.34 |
| `round_robin`    |       6 |       6 |              11.76 |            509.97 |   523.75 |   529.38 |
| `round_robin`    |       6 |      12 |              23.38 |            511.34 |   525.39 |   530.98 |
| `round_robin`    |       6 |      24 |              44.64 |            515.76 |   532.52 |   536.94 |
| `least_loaded`   |       6 |       1 |               1.96 |            509.64 |   528.25 |   533.54 |
| `least_loaded`   |       6 |       6 |              11.74 |            509.89 |   524.36 |   530.07 |
| `least_loaded`   |       6 |      12 |              23.30 |            512.44 |   524.27 |   531.19 |
| `least_loaded`   |       6 |      24 |              44.69 |            514.80 |   532.24 |   535.61 |
| `capacity_aware` |       6 |       1 |               1.96 |            509.31 |   527.84 |   531.23 |
| `capacity_aware` |       6 |       6 |              11.75 |            509.71 |   526.00 |   530.39 |
| `capacity_aware` |       6 |      12 |              23.33 |            511.62 |   523.85 |   531.42 |
| `capacity_aware` |       6 |      24 |              44.72 |            515.47 |   532.76 |   535.69 |

Throughput at 12 clients by worker count:

| Policy           | 3 workers | 6 workers | 12 workers |
| ---------------- | --------: | --------: | ---------: |
| `round_robin`    |     23.32 |     23.38 |      23.32 |
| `least_loaded`   |     23.28 |     23.30 |      23.33 |
| `capacity_aware` |     23.27 |     23.33 |      23.32 |

**Findings**

- **Throughput increased with client concurrency:** approximately 1.96 to 44.7 requests/s from 1 to 24 clients (about 22.8x). Mean request latency remained near 510–516 ms in the six-worker configurations; average trial P99 remained approximately 529–537 ms.
- **Increasing worker count did not materially improve throughput at fixed client concurrency.** At 12 clients, all reported means were between 23.27 and 23.38 requests/s. Simulated workers can overlap sleep-based inference, and advertised capacity is not an enforced concurrency limit. Worker saturation was not observed in this tested workload; these results do not establish real inference-server scalability.
- **`round_robin` and `capacity_aware` distributed requests evenly** in the homogeneous configurations (e.g., 50 requests per worker per 300-request trial with six workers).
- **`least_loaded` produced uneven request distribution.** With six workers and 12 clients, worker-1 served 53.73% of requests while worker-6 served none across the five trials. With 12 workers and 12 clients, worker-1, worker-10, and worker-11 served 47.47%, 48.60%, and 3.93%, respectively. Deterministic worker-ID tie-breaking and periodically reported load can favor certain workers. Randomized tie-breaking and fresher load estimates are potential improvements, not evaluated fixes.
- **All 54,000 measured requests succeeded.** This is a failure-free workload benchmark, not evidence of uninterrupted availability under arbitrary failures.

Data: [three-policy five-trial summary](docs/benchmark-results/routing/summary_3policies_5trials_300requests.csv). Figures: [three-policy scalability plots](docs/figures/scalability_3policies/).

### 9.1c Five-policy comparison with three homogeneous workers

To compare all five routing strategies under the same conditions, `power_of_two` and `adaptive` were additionally evaluated at **3 workers** and **1, 6, 12, and 24 concurrent clients**, with **5 trials and 300 measured requests per trial**. These two policies contributed **40 new trials and 12,000 successful requests**, with zero failures. The three-worker subset of Section 9.1b contributes another 60 trials.

| Evaluation                                                        | Policies | Workers      | Clients          |  Trials | Measured requests | Failures |
| ----------------------------------------------------------------- | -------: | ------------ | ---------------- | ------: | ----------------: | -------: |
| Three-policy scalability                                          |        3 | 3, 6, 12     | 1, 6, 12, 24     |     180 |            54,000 |        0 |
| Additional two-policy runs                                        |        2 | 3            | 1, 6, 12, 24     |      40 |            12,000 |        0 |
| Five-policy comparison (includes 60 reused trials)                |        5 | 3            | 1, 6, 12, 24     |     100 |            30,000 |        0 |
| **Unique total (excluding the earlier heterogeneous experiment)** |    **5** | **3, 6, 12** | **1, 6, 12, 24** | **220** |        **66,000** |    **0** |

Mean throughput (requests/s), averaged across five trials:

| Routing policy   | 1 client | 6 clients | 12 clients | 24 clients |
| ---------------- | -------: | --------: | ---------: | ---------: |
| `round_robin`    |     1.96 |     11.76 |      23.32 |      44.68 |
| `least_loaded`   |     1.96 |     11.75 |      23.28 |      44.61 |
| `capacity_aware` |     1.96 |     11.74 |      23.27 |      44.74 |
| `power_of_two`   |     1.96 |     11.70 |      23.20 |      44.65 |
| `adaptive`       |     1.96 |     11.69 |      23.27 |      44.43 |

Worker request distribution at 3 workers and 12 concurrent clients (1,500 measured requests per policy):

| Routing policy   | Worker 1 | Worker 2 | Worker 3 |
| ---------------- | -------: | -------: | -------: |
| `round_robin`    |   33.33% |   33.33% |   33.33% |
| `least_loaded`   |   59.00% |   33.00% |    8.00% |
| `capacity_aware` |   33.33% |   33.33% |   33.33% |
| `power_of_two`   |   35.73% |   32.00% |   32.27% |
| `adaptive`       |   37.40% |   36.60% |   26.00% |

Adaptive policy selections (1,500 measured requests per concurrency level):

| Concurrent clients | Round Robin | Least Loaded |
| -----------------: | ----------: | -----------: |
|                  1 |     100.00% |        0.00% |
|                  6 |      17.33% |       82.67% |
|                 12 |      23.47% |       76.53% |
|                 24 |      28.93% |       71.07% |

**Findings**

- All five policies achieved comparable throughput under the homogeneous workload. At 24 clients, mean throughput ranged from 44.43 to 44.74 requests/s.
- Round Robin and Capacity Aware achieved even request counts. Power of Two achieved approximately even distribution through randomized sampling. Adaptive improved distribution relative to Least Loaded at 12 clients, although it was less even than Round Robin.
- Adaptive selected Round Robin for every single-client request and predominantly selected Least Loaded at higher concurrency. These observations demonstrate workload-dependent policy selection, not a throughput improvement over fixed policies.
- The earlier heterogeneous experiment (Section 9.1) remains a separate evaluation showing the potential benefit of capacity normalization when workers differ in speed and capacity.
- Power of Two and Adaptive were not evaluated at 6 or 12 workers in this expanded experiment. The five-policy results therefore support a fixed-three-worker comparison, not a five-policy worker-count scaling claim. All routing scalability requests used one middleware endpoint; middleware-node scalability remains unmeasured.

Data: [five-policy three-worker summary](docs/benchmark-results/routing/summary_5policies_3workers_5trials_300requests.csv). Figures: [five-policy comparison plots](docs/figures/routing_5policies_3workers/). Use client-concurrency, latency, failure-rate and load-distribution plots from this dataset; do not interpret a fixed-three-worker plot as a worker-scaling experiment.

### 9.2 Worker failure and failover

Five trials intentionally stopped a worker while a compatible survivor remained. Heartbeat detection averaged **30.287 seconds**. The first _observed_ successful inference after the crash averaged **1.151 seconds**. **169/169 sampled inference requests succeeded**; safe retries were observed in the benchmark.

| Measure                             |     Mean |      P95 |
| ----------------------------------- | -------: | -------: |
| Failure detected                    | 30.287 s | 30.962 s |
| First successful observed inference |  1.151 s |  1.168 s |
| Confirmed retry                     |  5.346 s |  6.092 s |

The first successful probe is **not** a measurement of exact service downtime. Formal heartbeat detection and the request retry path are separate mechanisms.

### 9.3 Middleware leader failure

A three-node cluster was initialized with `middleware-3` as advisory leader. After terminating it, both surviving nodes agreed on `middleware-2` in all **5/5 trials**. **22/22 sampled inference requests succeeded**.

| Measure                                    |    Mean |     P95 |
| ------------------------------------------ | ------: | ------: |
| Both surviving peers detect leader failure | 3.613 s | 4.347 s |
| Replacement leader established             | 4.626 s | 5.059 s |
| First successful observed inference        | 2.658 s | 2.679 s |
| Coordination endpoint available            | 4.633 s | 5.061 s |

Inference remained available in sampled probes while leader election proceeded, illustrating that the elected leader is not a mandatory inference gateway.

### 9.4 Gossip and versioned state convergence

Three middleware nodes were used; each of five trials used unique worker IDs. The benchmark measured when **both remote nodes** observed the expected state.

| Operation                          | Mean full convergence |     P95 | Trials passed |
| ---------------------------------- | --------------------: | ------: | ------------: |
| Worker registration                |               3.623 s | 6.199 s |           5/5 |
| Controlled versioned gossip update |               2.446 s | 3.202 s |           5/5 |
| Controlled deletion tombstone      |               3.733 s | 6.468 s |           5/5 |

Reintroducing an older live version after a newer tombstone **did not resurrect the deleted worker** on any node in the final-state checks (5/5 trials). The test exercises controlled synthetic messages for versioned gossip and tombstones; it is not a full network-partition test. Fanout-1 randomized gossip accounts for variation in convergence time.

### 9.5 SQLite persistence overhead

The `VersionedWorkerRegistry` library was benchmarked with **8 simulated worker records**, **5 trials**, **50 measured operations per trial per mode**, and fresh temporary databases. The tests compare the same registry operations with no persistence store versus SQLite snapshot persistence. They are **single-process microbenchmarks**, not HTTP or inference benchmarks.

| Operation                   | In-memory mean (ms) | SQLite mean (ms) | Slowdown |
| --------------------------- | ------------------: | ---------------: | -------: |
| Local update                |              0.0413 |           5.2846 |  127.93x |
| Remote update               |              0.0196 |           4.2338 |  216.29x |
| Worker deletion             |              0.0357 |           5.1920 |  145.52x |
| Worker re-registration      |              0.0369 |           6.7311 |  182.45x |
| Direct SQLite snapshot save |                 N/A |           3.6872 |      N/A |
| Direct SQLite snapshot load |                 N/A |           1.0297 |      N/A |

SQLite adds a large **relative** cost compared with very fast in-memory updates, but the measured operations averaged several milliseconds. The persistence library provides durable snapshots and restoration primitives. **End-to-end middleware restart recovery is measured separately in Sections 9.6 and 9.7**, not by this microbenchmark.

### 9.6 Middleware restart and recovery (short outage)

A three-middleware, three-worker cluster was tested with SQLite persistence enabled. In each of **five independent trials**, middleware-2 was terminated and restarted after a short outage, before worker-2 permanently failed over to another middleware. The benchmark checks database restoration, successful worker re-registration, retained version counters, continued inference through a surviving middleware, rejoin convergence, and advisory leader agreement.

| Metric              |  Mean (s) | Min (s) | Max (s) | Sample std. dev. (s) |
| ------------------- | --------: | ------: | ------: | -------------------: |
| Middleware restart  | **1.779** |   1.755 |   1.814 |                0.022 |
| Recovery completion | **4.382** |   2.143 |   6.676 |                1.793 |
| Cluster convergence | **4.927** |   2.684 |   7.213 |                1.788 |

**Results:** All **5/5 trials** passed (**0 failed checks**). Middleware-2 restored its previous local worker record from SQLite; worker-2 re-registered, allowing recovery to complete. The worker's version increased after restart rather than resetting. Sampled inference requests continued succeeding via surviving middleware during the outage, and the restarted middleware eventually rejoined a converged three-node cluster.

Startup time was consistent across trials, while recovery and convergence varied more. Worker re-registration, gossip timing, and scheduling may contribute, but the experiment does not isolate these causes. **All three durations are measured from the restart trigger**; recovery and convergence durations are cumulative, not additional delays to sum.

### 9.7 Extended middleware outage and worker failover

To test a different recovery outcome, middleware-2 remained offline until worker-2 detected the failure and re-registered with a surviving middleware. Middleware-2 then restarted with its original SQLite database, containing an old local record for worker-2. The test verified that this record stayed pending rather than becoming an active local worker, that fresh gossip discovered the worker under its new owner, and that remote inference routing remained functional.

The experiment used the same **three-middleware, three-worker** configuration for **five independent trials**.

| Metric                                |   Mean (s) | Min (s) | Max (s) | Sample std. dev. (s) |
| ------------------------------------- | ---------: | ------: | ------: | -------------------: |
| Worker failover                       | **10.174** |  10.156 |  10.191 |                0.014 |
| Middleware restart                    |  **1.745** |   1.730 |   1.759 |                0.011 |
| Remote worker discovery after restart |  **1.716** |   0.549 |   2.866 |                0.819 |
| Recovery timeout observed             | **45.060** |  45.007 |  45.142 |                0.057 |

**Results:** All **5/5 trials** passed (**0 failed checks**). Worker-2 moved to middleware-1 in every trial. Both surviving middleware nodes continued serving sampled inference requests. After middleware-2 restarted, its former local worker remained unverified and non-routable locally. Fresh gossip revealed worker-2's new owner, and middleware-2 successfully routed inference remotely.

At the configured **45-second recovery grace period**, middleware-2 reported `recovery_timed_out = true` and `recovery_complete = false`, reflecting unresolved old local ownership rather than a successful local recovery. **This timeout is expected, not a 45-second service outage**: inference succeeded through the restarted middleware before and after the timeout observation.

### 9.8 Restart-recovery comparison and raw data

| Property                                   | Short outage                          | Extended outage                  |
| ------------------------------------------ | ------------------------------------- | -------------------------------- |
| Worker-2 behavior                          | Re-registers with original middleware | Migrates to middleware-1         |
| SQLite state restored                      | Yes                                   | Yes                              |
| Mean middleware restart                    | 1.779 s                               | 1.745 s                          |
| Local recovery result                      | Completed after verification          | Remains pending; later times out |
| Old local worker made immediately routable | No                                    | No                               |
| Remote routing after restart               | Functional                            | Functional for migrated worker   |
| Successful trials                          | **5/5**                               | **5/5**                          |

These cases demonstrate two distinct recovery paths: a short outage can complete local re-verification, whereas a longer outage can change worker ownership. In both cases, restored records are checked before being trusted for routing. The tests validate controlled local failures, not arbitrary simultaneous failures or network partitions, and do not establish a continuous uptime percentage.

The curated CSV files below contain the exact per-trial measurements used in these tables:

- [Short-outage restart recovery — five trials](docs/benchmark-results/restart_recovery_5_trials.csv)
- [Extended-outage worker failover — five trials](docs/benchmark-results/long_outage_recovery_5_trials.csv)

### 9.9 Middleware startup with and without persistence

Three local trials compared a newly started middleware process with persistence disabled (`--no-persistence`) against persistence enabled with an **empty** SQLite database. The benchmark launched a separate middleware subprocess for each configuration, used an HTTP `/health` response as its startup-completion event, and alternated measurement order between trials. It used temporary directories and dynamic loopback ports.

| Configuration             | Trial 1 (s) | Trial 2 (s) | Trial 3 (s) |  Mean (s) |
| ------------------------- | ----------: | ----------: | ----------: | --------: |
| In-memory only            |       0.598 |       0.568 |       0.568 | **0.578** |
| SQLite enabled (empty DB) |       0.564 |       0.571 |       0.575 | **0.570** |

The observed **8 ms difference** is small relative to total process startup time and does not establish a performance advantage for SQLite. These startup measurements do not include restoration of nonempty worker records; worker-count scaling is evaluated separately below.

[Startup comparison CSV](docs/benchmark-results/startup_comparison.csv) · [Startup comparison chart](docs/figures/persistence_startup_comparison.png)

### 9.10 Recovery scaling with persisted worker count

A temporary SQLite database was seeded with **1, 3, or 5 workers**. For each of **three trials per configuration**, middleware was started, restored workers were checked as _pending_, and each worker was re-registered through HTTP before routing eligibility was checked. The reported values are means across three trials.

| Persisted workers | Startup to `/health` (s) | Batch re-registration (s) | Registry routing eligibility (s) |
| ----------------: | -----------------------: | ------------------------: | -------------------------------: |
|                 1 |                **0.573** |                     0.007 |                            0.030 |
|                 3 |                **0.578** |                     0.030 |                            0.047 |
|                 5 |                **0.568** |                     0.061 |                            0.065 |

Startup remained near 0.57 seconds across these small worker counts. Total batch re-registration time increased as worker count grew. The routing-eligibility check measures appearance in `GET /routing/candidates`, **not** actual successful inference through separately running worker processes. Registration and eligibility timings start **after** the middleware health check; do not add or compare them to the earlier short-outage recovery durations without accounting for different experiments and event origins.

All **9 configurations/trials** completed successfully, with the expected number of pending records restored and registered workers becoming eligible.

[Recovery scaling CSV](docs/benchmark-results/recovery_worker_scaling.csv) · [Recovery scaling chart](docs/figures/recovery_worker_scaling.png)

### 9.11 Sequential versus concurrent registry updates

Each of three trials registered and updated **10 workers** using either sequential requests or a `ThreadPoolExecutor` with up to **8 concurrent HTTP clients**. The benchmark used temporary middleware instances with SQLite enabled, verified the resulting registry count, and recorded completed operations per second.

| Operation         | Sequential throughput (ops/s) | Concurrent throughput (ops/s) | Concurrent / sequential |
| ----------------- | ----------------------------: | ----------------------------: | ----------------------: |
| Registration      |                     **96.24** |                    **192.52** |               **2.00x** |
| Heartbeat updates |                     **85.91** |                    **185.84** |               **2.16x** |

In this local, small-batch test, concurrent requests achieved roughly twice the throughput. The result reflects HTTP request overlap and middleware execution under the configured workload; it does **not** prove that SQLite writes execute in parallel or that the same speedup holds for larger clusters. These figures are the arithmetic mean of each trial's measured throughput.

[Concurrent updates CSV](docs/benchmark-results/concurrent_updates.csv) · [Concurrent updates chart](docs/figures/concurrent_registry_updates.png)

### 9.12 Verification and leader-independent recovery

The final verification completed successfully:

| Check                                                    | Result                                        |
| -------------------------------------------------------- | --------------------------------------------- |
| Short-outage CSV validation                              | **5/5** trials valid, 0 reported failures     |
| Extended-outage CSV validation                           | **5/5** trials valid, 0 reported failures     |
| SQLite startup benchmark                                 | **3 trials per mode** completed               |
| Recovery scaling                                         | **3 trials each** at 1, 3, and 5 workers      |
| Sequential/concurrent registry operations                | **3 trials per mode per operation** completed |
| Local restart recovery without an active advisory leader | **1/1 unit test passed**                      |
| Full Python regression suite                             | **209/209 tests passed**, 0 failures          |
| Generated fault-tolerance evaluation figures             | **9 PNG charts**                              |

The leader-independent test simulates the absence of an elected advisory leader, restores a pending local worker from SQLite, re-registers it, and confirms recovery completion and routing-candidate eligibility. This demonstrates that the **local recovery path** does not require leader status, but is **not** a live three-node leader-crash or network-partition test.

**Validation scope:** The CSV checker verifies headers, five trials per restart scenario, finite nonnegative durations, zero reported assertion failures, and the short-outage milestone ordering. It does not independently audit every recorded timestamp against full middleware and worker log archives. A full time-series measurement of temporary registry inconsistencies during gossip has not been collected.

### 9.13 Figures and published benchmark data

The fault-tolerance figures, historical routing figures, and updated five-trial routing figure sets are listed below. Gossip and leader charts use **aggregated historical measurements**, not reconstructed individual trials.

| Figure                                                                          | Description                                                                   |
| ------------------------------------------------------------------------------- | ----------------------------------------------------------------------------- |
| [Short-outage trials](docs/figures/short_outage_trials.png)                     | Restart, recovery, and convergence milestones across five trials              |
| [Short-outage timeline](docs/figures/short_outage_timeline.png)                 | Mean cumulative milestones after restart                                      |
| [Extended-outage trials](docs/figures/long_outage_trials.png)                   | Failover, restart, and remote-discovery durations                             |
| [Restart comparison](docs/figures/restart_comparison.png)                       | Short- and extended-outage restart means and sample SD                        |
| [Gossip convergence](docs/figures/gossip_convergence.png)                       | Mean and P95 registration, update, and tombstone convergence                  |
| [Leader-failure milestones](docs/figures/leader_failure_milestones.png)         | Observed advisory leader replacement and inference milestones                 |
| [SQLite startup comparison](docs/figures/persistence_startup_comparison.png)    | Empty SQLite database versus in-memory startup                                |
| [Worker-count recovery scaling](docs/figures/recovery_worker_scaling.png)       | Startup, batch re-registration, and candidate eligibility                     |
| [Concurrent registry updates](docs/figures/concurrent_registry_updates.png)     | Sequential/concurrent HTTP throughput                                         |
| [Earlier throughput vs workers](docs/figures/routing_throughput_vs_workers.png) | Historical one-trial routing sweep                                            |
| [Earlier latency vs clients](docs/figures/routing_latency_vs_clients.png)       | Historical one-trial P95 and P99 latency                                      |
| [Earlier requests per worker](docs/figures/routing_load_distribution.png)       | Historical one-trial worker distribution                                      |
| [Three-policy scalability figures](docs/figures/scalability_3policies/)         | Five-trial worker/client scalability, latency, failures and load distribution |
| [Five-policy routing figures](docs/figures/routing_5policies_3workers/)         | Five-trial fixed-three-worker comparison                                      |

![Mean short-outage recovery timeline](docs/figures/short_outage_timeline.png)

![Recovery scaling by number of persisted workers](docs/figures/recovery_worker_scaling.png)

All curated CSVs are stored under `docs/benchmark-results/`. Raw fault-tolerance output and logs remain in the Git-ignored `results/` directory. The updated routing sweep stores raw per-request CSVs and trial summaries in timestamped, Git-ignored directories under `docs/benchmark-results/routing/`; curated top-level `summary_*.csv` files are retained for publication. The earlier `summary.csv` is preserved separately. The original worker-failure, leader-failure, gossip-convergence, and SQLite microbenchmark tables above come from earlier runs; see their corresponding curated CSVs where included in the repository.

### 9.14 Reproduce the benchmarks and charts

All commands below run from the repository root with the virtual environment active. **Multi-node Bash failure tests intentionally stop processes**: only run them when the normal cluster is stopped and required ports are free.

```bash
# Runs unit tests; does not require a running cluster
python -m unittest discover -s tests -p 'test_*.py' -v

# Validate the committed short- and extended-outage CSV files
python scripts/validate_fault_tolerance_results.py

# Simulated leader unavailability, not a multi-node failure
python -m unittest discover -s tests -p 'test_recovery_without_leader.py' -v

# Real temporary HTTP middleware processes with dynamic ports
python scripts/benchmark_recovery_gaps.py --trials 3 --workers 1,3,5 --concurrent-workers 10

# In-process SQLite versus memory microbenchmark
python scripts/benchmark_persistence_overhead.py --trials 5 --operations 50 --workers 8

# Generate or refresh docs/figures/*.png (requires matplotlib)
python -m pip install matplotlib
python scripts/plot_fault_tolerance_results.py

```

**Updated routing benchmark reproduction** (run separately from the other cluster tests):

```bash
# Full three-policy scalability sweep (approximately 3 hours in the measured run)
PYTHON=python \
WORKER_COUNTS="3 6 12" \
CLIENT_COUNTS="1 6 12 24" \
POLICIES="round_robin least_loaded capacity_aware" \
TRIALS=5 REQUESTS=300 WARMUP_REQUESTS=12 \
bash scripts/benchmark_scaling.sh

# Additional two policies, restricted to three workers (approximately 39 minutes)
PYTHON=python \
WORKER_COUNTS="3" \
CLIENT_COUNTS="1 6 12 24" \
POLICIES="power_of_two adaptive" \
TRIALS=5 REQUESTS=300 WARMUP_REQUESTS=12 \
bash scripts/benchmark_scaling.sh
```

Warm-up requests are not included in the measured totals; use the same warm-up setting in both runs. The commands specify 12 warm-up requests for reproduction. Runtime is dominated by single-client configurations and varies by machine.

**Curate and plot the routing data.** Each benchmark run generates a unique timestamped output directory under `docs/benchmark-results/routing/`. Replace `FIRST_FOLDER` and `SECOND_FOLDER` with the directory names reported at the end of your respective benchmark runs.

```bash
DIR="docs/benchmark-results/routing"
FIRST="$DIR/FIRST_FOLDER/summary.csv"
SECOND="$DIR/SECOND_FOLDER/summary.csv"

cp "$FIRST" "$DIR/summary_3policies_5trials_300requests.csv"

{
    awk -F, 'NR==1 || $2 ~ /^w3_c/' "$FIRST"
    awk -F, 'NR>1 && $2 ~ /^w3_c/' "$SECOND"
} > "$DIR/summary_5policies_3workers_5trials_300requests.csv"

# Expected: 181 and 101 lines (including headers)
wc -l "$DIR/summary_3policies_5trials_300requests.csv" \
      "$DIR/summary_5policies_3workers_5trials_300requests.csv"
```

Configure the plotting script's policy list to match each dataset (three policies for the full scalability dataset, all five for the three-worker comparison).

```bash
# With the original three policies in the plot configuration
python scripts/plot_performance_results.py \
    --input "$DIR/summary_3policies_5trials_300requests.csv" \
    --output-dir docs/figures/scalability_3policies \
    --fixed-workers 6 --fixed-clients 12

# With all five policies in the plot configuration
python scripts/plot_performance_results.py \
    --input "$DIR/summary_5policies_3workers_5trials_300requests.csv" \
    --output-dir docs/figures/routing_5policies_3workers \
    --fixed-workers 3 --fixed-clients 12
```

Existing multi-node fault-tolerance benchmarks:

```bash
# Requires a healthy running cluster; intentionally terminates worker-1
python scripts/run_worker_failure_trials.py

# Requires three healthy middleware nodes; intentionally terminates middleware-3
python scripts/benchmark_leader_failure.py --trial 1

# Requires healthy middleware peers; injects synthetic registry updates
python scripts/benchmark_gossip_convergence.py --trial 1

# Each test starts/stops a local cluster; uses fixed middleware/worker ports
PYTHON=python bash scripts/test_restart_recovery.sh
PYTHON=python bash scripts/test_long_outage_recovery.sh
```

The new benchmark produces `results/fault_tolerance/startup_comparison.csv`, `recovery_worker_scaling.csv`, and `concurrent_updates.csv`, plus temporary middleware logs. These CSVs were copied to `docs/benchmark-results/` for publication. The restart tests append their raw trial rows to `results/restart_recovery.csv` and `results/long_outage_recovery.csv`. The earlier heterogeneous routing comparison uses `results/routing/`; the updated routing sweeps use timestamped folders under `docs/benchmark-results/routing/`.

**Benchmark interpretation:** These are local Flask simulations using simulated AI workloads and loopback networking. Some tests use `time.perf_counter()` for elapsed durations while the shell-based restart tests use wall-clock observations; no distributed clock synchronization is claimed. Results vary with host performance, process scheduling, polling intervals, worker heartbeat settings, and gossip randomness. Sample sizes are small (three or five trials), and no uninterrupted-service guarantee under arbitrary failures is implied.

## 10. Project Structure

```text
distributed_middleware/
├── README.md
├── requirements.txt
├── src/
│   ├── client.py
│   ├── middleware/
│   │   ├── middleware.py
│   │   ├── routing.py
│   │   ├── distributed_routing.py
│   │   ├── registry.py
│   │   ├── replication.py
│   │   ├── failure_detector.py
│   │   ├── peers.py
│   │   ├── gossip.py
│   │   ├── election.py
│   │   └── persistence.py
│   └── worker/
│       ├── worker.py
│       ├── heartbeat.py
│       └── metrics.py
├── scripts/
│   ├── start_middleware_nodes.sh
│   ├── start_workers.sh
│   ├── test_restart_recovery.sh
│   ├── test_long_outage_recovery.sh
│   ├── benchmark_recovery_gaps.py
│   ├── validate_fault_tolerance_results.py
│   ├── plot_fault_tolerance_results.py
│   ├── benchmark_scaling.sh         # Routing scalability sweep
│   └── plot_performance_results.py  # Routing scalability figures
├── tests/
│   ├── test_recovery_without_leader.py
│   └── ...                      # Other unit and regression tests
└── docs/
    ├── DEMO.md                  # Step-by-step live demo
    ├── benchmark-results/       # Curated benchmark CSVs (routing/ includes five-trial summaries)
    └── figures/                 # Fault-tolerance and routing benchmark figures
```

The repository also includes other benchmark and test scripts. The `run/`, `logs/`, `results/`, and local `data/` database directories are generated during execution and are not committed. The three new benchmark CSVs and selected original trial CSVs are published in `docs/benchmark-results/`.

## 11. Division of Work

| Area                         | Yingyu Gu                                                                                          | Joseph                                                                                           |
| ---------------------------- | -------------------------------------------------------------------------------------------------- | ------------------------------------------------------------------------------------------------ |
| Worker processes and client  | Middleware integration and routing interfaces                                                      | Worker implementation, registration, metrics, heartbeat sending, simulated inference, and client |
| Routing and failure handling | Routing strategies, distributed routing, retries/quarantine, heartbeat receiver, failure detector  | Worker-side failure/reconnection behavior and workload tests                                     |
| Middleware membership        | Peer management, gossip reception, state merging                                                   | Gossip transport/sending and integration support                                                 |
| Replication and consistency  | Versioned registry integration, remote state handling                                              | Replication versions and conflict-resolution logic                                               |
| Leader election              | Priority-based advisory election and leader failover logic                                         | Crash/restart testing and integration support                                                    |
| Persistence and recovery     | SQLite snapshot store, registry persistence integration and tests                                  | Middleware startup/restart recovery integration                                                  |
| Evaluation                   | Worker/leader failure, gossip convergence, SQLite overhead, short-/long-outage recovery evaluation | Routing performance, throughput, concurrency, scalability                                        |
| Shared work                  | Architecture, integration, debugging, demonstrations, final documentation                          | Architecture, integration, debugging, demonstrations, final documentation                        |

The division above describes the principal areas of responsibility. Shared integration and review involved both team members.

## 12. Known Limitations

- Workers simulate inference; the system does not run real AI models.
- Experiments use local loopback networking, so they do not establish WAN-scale performance.
- Gossip provides eventual convergence, not immediate agreement between middleware nodes.
- Advisory leader election does not implement quorum consensus, fencing, or guaranteed single leadership during partitions.
- SQLite persistence and middleware restart recovery are integrated and tested locally; they do not guarantee recovery under disk corruption, permanent storage failure, or arbitrary network partitions.
- Registry persistence and gossip do not by themselves guarantee that a recovered worker is reachable; revalidation is required before routing. An unresolved local worker may cause an expected recovery timeout even when remote inference is available.
- Recovery with an unavailable leader was tested with simulated advisory-leader state; a live multi-node leader-outage recovery experiment and full partition tests were not performed.
- The new scaling and concurrency measurements were limited to 1–5 persisted workers and 10 HTTP operation targets; routing eligibility does not itself prove worker inference reachability.
- Full log-to-CSV timestamp audits and time-series measurements of temporary inconsistent middleware registry views remain outside the current test coverage.
- The routing scalability sweep measures a single middleware endpoint and homogeneous sleep-based inference, with advisory rather than enforced worker capacity. All five policies were compared only at three workers; six- and twelve-worker scaling was evaluated for three policies.
- The Bash process scripts can encounter PID differences on Windows/Git Bash; verify process ownership when cleaning up a cluster.

## 13. Troubleshooting

**Connection refused:** Verify the service is running with `curl http://127.0.0.1:8000/health`, inspect `logs/middleware-1.log`, and confirm the port is not occupied by an older process. Also check worker logs in `logs/worker-1.log` and verify the virtual environment is active.

**No worker supports the model:** Start the workers with `MODELS=llama` (the cluster-script default); check `GET /workers` and `GET /routing/candidates?model=llama`.

**Nodes disagree immediately after startup:** Allow time for peer discovery, gossip, and leader election; check `/peers`, `/replication/workers`, and `/election/status` on each node.

**Recovery reports pending workers or timeout:** Check `/recovery/status`. Local records restored from SQLite require worker re-registration before they become locally routable. If the worker failed over to another middleware, the old owner can retain an unresolved local record and report `recovery_timed_out = true` even though the cluster continues serving inference. Check `/replication/workers` and `/routing/candidates?model=llama` for the worker's current owner.

**Restarted process does not bind its port:** `stop_all.sh` may have left a native Windows process running. From Git Bash on Windows, inspect port ownership using `netstat -ano | findstr ":8000"` (or `:8001`, `:8002`, `:9101`, etc.) and the command line of the returned PID through PowerShell `Get-CimInstance Win32_Process`. **Only terminate PIDs after confirming they belong to this project**; avoid killing every Python process or assuming stale `run/*.pid` files correspond to native listener PIDs.

**Need a different Python executable:** Prefix scripts with `PYTHON=python` or another appropriate interpreter path.

**Workers register but remote inference does not work:** Remote routing is off unless `--distributed-routing` is set. Inspect `/routing/candidates?model=llama`, peer health, and the remote owner/host/port restrictions. Defaults allow `127.0.0.1` and worker ports `9100–9199`; external deployment needs explicitly configured trust and address restrictions.

**Leader election seems inconsistent immediately after a crash:** Wait for the peer-discovery cycle, then inspect `/peers` and `/election/status` on **both** survivors. Advisory leadership is derived from their local health views and is not quorum consensus.
